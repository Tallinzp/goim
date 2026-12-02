package sdk

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testmongo"
	"github.com/Tallinzp/goim/internal/testredis"
)

// The NOTIFY end-to-end tests: inline and by pull, a missed notify, Catchup,
// and a slow reader. They need real Redis and MongoDB (make test-local) and
// skip under make test.

// device starts an SDK client for uid on platform p through g (the token for p,
// as onlineOn), applies mod, and waits until it is online.
func (st *stack) device(uid string, p clientpb.Platform, g *gw, mod func(*Config)) (*Client, *liveRec) {
	st.t.Helper()
	name := map[clientpb.Platform]string{clientpb.Platform_PLATFORM_MOBILE: "mobile", clientpb.Platform_PLATFORM_PC: "pc"}[p]
	c, r := st.client(uid, &MemStore{}, []string{g.addr}, func(cfg *Config) {
		cfg.Platform = p
		cfg.Token = func(context.Context, bool) (string, error) {
			now := time.Now().UnixMilli()
			return auth.Sign(st.jwt, auth.Claims{UID: uid, AppID: "app", Platform: name, IatMs: now - 1000, ExpMs: now + 3_600_000})
		}
		if mod != nil {
			mod(cfg)
		}
	})
	c.Connect()
	r.next(st.t, EventOnline)
	return c, r
}

// poll waits up to d until f() is true, every 10ms; it fails t with what.
func poll(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("not within %v: %s", d, what)
}

// messages waits up to d until r's EventMessages for conv hold n messages in
// all and returns those events (r.got is not moved).
func (r *liveRec) messages(t *testing.T, conv string, n int, d time.Duration) []Event {
	t.Helper()
	var out []Event
	poll(t, "messages for "+conv, d, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		out = out[:0]
		total := 0
		for _, e := range r.evs {
			if e.Kind == EventMessages && e.Conv == conv {
				out = append(out, e)
				total += len(e.Msgs)
			}
		}
		return total >= n
	})
	return out
}

// synced waits up to d for an EventSynced whose Convs name conv.
func (r *liveRec) synced(t *testing.T, conv string, d time.Duration) {
	t.Helper()
	poll(t, "EventSynced naming "+conv, d, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, e := range r.evs {
			if e.Kind != EventSynced {
				continue
			}
			for _, c := range e.Convs {
				if c.ID == conv {
					return true
				}
			}
		}
		return false
	})
}

// all returns a copy of r's events.
func (r *liveRec) all() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.evs)
}

// noMessages fails t if r holds an EventMessages for conv after d.
func (r *liveRec) noMessages(t *testing.T, conv string, d time.Duration) {
	t.Helper()
	time.Sleep(d)
	if got := delivered(r.all(), conv); len(got) != 0 {
		t.Fatalf("unexpected messages %v", got)
	}
}

func eqStrings(t *testing.T, who string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: delivered %v, want %v", who, got, want)
	}
}

func convHeld(c *Client, conv string) (Conv, bool) {
	for _, e := range c.Conversations() {
		if e.ID == conv {
			return e, true
		}
	}
	return Conv{}, false
}

func TestE2ENotifyInlineAndByPull(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a, ra := st.device(ua, clientpb.Platform_PLATFORM_MOBILE, g, nil)
	_, ra2 := st.device(ua, clientpb.Platform_PLATFORM_PC, g, nil)
	b, rb := st.device(ub, clientpb.Platform_PLATFORM_MOBILE, g, nil)
	conv, err := msgstore.SingleConv("app", ua, ub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. An inline message; B does not know the conversation, so it syncs.
	if _, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m1", Body: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	evs := rb.messages(t, conv, 1, 5*time.Second)
	if len(evs) != 1 || evs[0].ByPull || len(evs[0].Msgs) != 1 {
		t.Fatalf("B events = %+v, want one inline event", evs)
	}
	m := evs[0].Msgs[0]
	if m.Seq != 1 || m.From != ua || m.FromDev != a.DeviceID() || string(m.Body) != "hi" {
		t.Fatalf("B's message = %v", m)
	}
	if evs := ra2.messages(t, conv, 1, 5*time.Second); len(evs) != 1 || evs[0].ByPull || evs[0].Msgs[0].Seq != 1 {
		t.Fatalf("A2 events = %+v, want seq 1 inline", evs)
	}
	rb.synced(t, conv, 5*time.Second)
	poll(t, "B holds 1", 5*time.Second, func() bool {
		e, ok := convHeld(b, conv)
		return ok && e.Last == 1 && e.Held == 1
	})
	ra.noMessages(t, conv, time.Second) // A sent it: excluded

	// 2. A body too big for inline: a plain notify, then a pull.
	if _, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m2", Body: []byte(strings.Repeat("x", 2000))}); err != nil {
		t.Fatal(err)
	}
	evs = rb.messages(t, conv, 2, 5*time.Second)
	if last := evs[len(evs)-1]; !last.ByPull || last.Msgs[0].Seq != 2 {
		t.Fatalf("B's second event = %+v, want seq 2 by pull", last)
	}
	poll(t, "notifies_total{plain} >= 1", 5*time.Second, func() bool {
		return counter(t, g.reg, "goim_gateway_notifies_total", "result", "plain") >= 1
	})
	ra2.messages(t, conv, 2, 5*time.Second) // A2 holds 2 before seq 3 comes

	// 3. B answers inline; A's own Send moved its Held to 2.
	if _, err := b.Send(ctx, Outgoing{Conv: conv, Cmid: "m3", Body: []byte("yo")}); err != nil {
		t.Fatal(err)
	}
	ra.messages(t, conv, 1, 5*time.Second)
	ra2.messages(t, conv, 3, 5*time.Second)
	time.Sleep(500 * time.Millisecond)
	eqStrings(t, "B", delivered(rb.all(), conv), []string{"1/i", "2/p"})
	eqStrings(t, "A", delivered(ra.all(), conv), []string{"3/i"})
	eqStrings(t, "A2", delivered(ra2.all(), conv), []string{"1/i", "2/p", "3/i"})
}

// missed starts A and B, sends m1 (B gets "1/i"), then sends m2 while B's
// notify target (its sess field) is gone, and writes the field back. bmod
// changes B's config. send sends a message from A to B.
func missed(t *testing.T, bmod func(*Config)) (b *Client, rb *liveRec, conv string, send func(cmid string)) {
	t.Helper()
	testmongo.Require(t)
	st := newStack(t)
	reg := st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a, _ := st.device(ua, clientpb.Platform_PLATFORM_MOBILE, g, nil)
	b, rb = st.device(ub, clientpb.Platform_PLATFORM_MOBILE, g, bmod)
	var err error
	if conv, err = msgstore.SingleConv("app", ua, ub); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	send = func(cmid string) {
		t.Helper()
		if _, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: cmid, Body: []byte(cmid)}); err != nil {
			t.Fatal(err)
		}
	}
	send("m1")
	rb.messages(t, conv, 1, 5*time.Second)
	key := "sess:{" + ub + "}"
	field, err := st.rdb.HGet(ctx, key, "app:mobile").Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := st.rdb.HDel(ctx, key, "app:mobile").Err(); err != nil {
		t.Fatal(err)
	}
	send("m2")
	poll(t, "msg read the sessions for m2", 5*time.Second, func() bool {
		return counter(t, reg, "goim_msg_notify_msgs_total", "result", "inline") == 2
	})
	if err := st.rdb.HSet(ctx, key, "app:mobile", field).Err(); err != nil {
		t.Fatal(err)
	}
	return
}

func TestE2EMissedInlineNotifyIsPulledAtTheNext(t *testing.T) {
	_, rb, conv, send := missed(t, nil)
	time.Sleep(time.Second)
	eqStrings(t, "B before m3", delivered(rb.all(), conv), []string{"1/i"})
	send("m3")
	evs := rb.messages(t, conv, 3, 5*time.Second)
	last := evs[len(evs)-1]
	if !last.ByPull || len(last.Msgs) != 2 || last.Msgs[0].Seq != 2 || last.Msgs[1].Seq != 3 {
		t.Fatalf("last event = %+v, want seqs 2 and 3 by pull", last)
	}
	time.Sleep(500 * time.Millisecond)
	eqStrings(t, "B", delivered(rb.all(), conv), []string{"1/i", "2/p", "3/p"})
}

func TestE2ECatchupFetchesAMissedMessage(t *testing.T) {
	// A long storm window: the timed catch-up after the sync does not fire
	// here (Task 3 pins it on fake time).
	b, rb, conv, _ := missed(t, func(c *Config) {
		c.Windows.Storm = Window{10 * time.Minute, 10 * time.Minute}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if e, ok := convHeld(b, conv); !ok || e.Last != 2 || e.Held != 1 {
		t.Fatalf("after Sync: %+v, %v; want Last 2, Held 1", e, ok)
	}
	b.Catchup(conv)
	evs := rb.messages(t, conv, 2, 5*time.Second)
	if last := evs[len(evs)-1]; !last.ByPull || len(last.Msgs) != 1 || last.Msgs[0].Seq != 2 {
		t.Fatalf("last event = %+v, want seq 2 by pull", last)
	}
	time.Sleep(500 * time.Millisecond)
	eqStrings(t, "B", delivered(rb.all(), conv), []string{"1/i", "2/p"})
}

