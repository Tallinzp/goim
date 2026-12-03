package sdk

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/testmongo"
	"github.com/Tallinzp/goim/internal/testredis"
	"google.golang.org/protobuf/proto"
)

// The group end-to-end tests: create, add, leave and rejoin; a removal seen
// by an offline device; the limits. They need real Redis and MongoDB (make
// test-local) and skip under make test. Each step waits for its events
// before the next: a later message's notify can overtake an earlier one's.

const mobile = clientpb.Platform_PLATFORM_MOBILE

// change returns the GroupChange of the message with seq in r's events for
// conv; it fails t on a missing or user message, or an undecodable body.
func change(t *testing.T, r *liveRec, conv string, seq int64) *clientpb.GroupChange {
	t.Helper()
	for _, e := range r.all() {
		if e.Kind != EventMessages || e.Conv != conv {
			continue
		}
		for _, m := range e.Msgs {
			if m.Seq != seq {
				continue
			}
			var ch clientpb.GroupChange
			if m.Kind != clientpb.MsgKind_MSG_KIND_SYSTEM || proto.Unmarshal(m.Body, &ch) != nil {
				t.Fatalf("message %v, want a system message with a GroupChange", m)
			}
			return &ch
		}
	}
	t.Fatalf("no message %d of %s", seq, conv)
	return nil
}

// wantChange fails t unless ch has op, actor and uids.
func wantChange(t *testing.T, ch *clientpb.GroupChange, op clientpb.GroupOp, actor string, uids ...string) {
	t.Helper()
	if ch.Op != op || ch.Actor != actor || !slices.Equal(ch.Uids, uids) {
		t.Fatalf("change %v, want %v by %s of %v", ch, op, actor, uids)
	}
}

// wantEmptyPage fails t unless a pull of conv after after is an empty OK page.
func wantEmptyPage(ctx context.Context, t *testing.T, c *Client, conv string, after int64) {
	t.Helper()
	if p, err := c.Pull(ctx, conv, after, 0); err != nil || len(p.Msgs) != 0 || p.More {
		t.Fatalf("Pull after %d = %d messages, more %v, %v; want an empty page", after, len(p.Msgs), p.More, err)
	}
}

// heldSeqs is the seqs of delivered(r's events, conv), without how.
func heldSeqs(r *liveRec, conv string) string {
	var out []string
	for _, d := range delivered(r.all(), conv) {
		out = append(out, strings.Split(d, "/")[0])
	}
	return fmt.Sprint(out)
}

func TestE2EGroupCreateAddLeaveRejoin(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	gw := st.gateway(nil)
	ua, ub, uc := testredis.UID(), testredis.UID(), testredis.UID()
	a, ra := st.device(ua, mobile, gw, nil)
	_, rb := st.device(ub, mobile, gw, nil)
	c, rc := st.device(uc, mobile, gw, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	call := func(seq int64, f func() (GroupResult, error)) string {
		t.Helper()
		res, err := f()
		if err != nil || res.Seq != seq {
			t.Fatalf("group call = %+v, %v; want seq %d", res, err, seq)
		}
		return res.Conv
	}
	var g string
	send := func(seq int64) {
		t.Helper()
		if s, err := a.Send(ctx, Outgoing{Conv: g, Body: []byte(fmt.Sprintf("m%d", seq))}); err != nil || s.Seq != seq {
			t.Fatalf("Send = %+v, %v; want seq %d", s, err, seq)
		}
	}

	// 1. A creates the group of A and B; A gets no event for its own change.
	g = call(1, func() (GroupResult, error) { return a.GroupCreate(ctx, []string{ub}) })
	rb.messages(t, g, 1, 5*time.Second)
	ch := change(t, rb, g, 1)
	wantChange(t, ch, clientpb.GroupOp_GROUP_OP_CREATE, ua, ua, ub)
	if ch.Owner != ua {
		t.Fatalf("change %v, want owner %s", ch, ua)
	}
	if e, ok := convHeld(a, g); !ok || e.Held != 1 {
		t.Fatalf("A's entry %+v, %v; want Held 1", e, ok)
	}
	eqStrings(t, "A", delivered(ra.all(), g), nil)
	// 2. A adds C: C's first message comes by pull (Held 0, seq 2).
	call(2, func() (GroupResult, error) { return a.GroupAdd(ctx, g, []string{uc}) })
	rb.messages(t, g, 2, 5*time.Second)
	rc.messages(t, g, 1, 5*time.Second)
	wantChange(t, change(t, rc, g, 2), clientpb.GroupOp_GROUP_OP_ADD, ua, uc)
	// 3. A sends m3.
	send(3)
	rb.messages(t, g, 3, 5*time.Second)
	rc.messages(t, g, 2, 5*time.Second)
	// 4. C leaves: A and B get the notice, C's own call moves its Held.
	call(4, func() (GroupResult, error) { return c.GroupLeave(ctx, g) })
	ra.messages(t, g, 1, 5*time.Second)
	rb.messages(t, g, 4, 5*time.Second)
	wantChange(t, change(t, ra, g, 4), clientpb.GroupOp_GROUP_OP_LEAVE, uc, uc)
	wantChange(t, change(t, rb, g, 4), clientpb.GroupOp_GROUP_OP_LEAVE, uc, uc)
	if e, ok := convHeld(c, g); !ok || e.Held != 4 {
		t.Fatalf("C's entry %+v, %v; want Held 4", e, ok)
	}
	// 5. A sends m5: C, a former member, gets nothing and reads nothing past 4.
	send(5)
	rb.messages(t, g, 5, 5*time.Second)
	time.Sleep(time.Second) // not a proof on a slow box: the final check is
	if got := fmt.Sprint(delivered(rc.all(), g)); got != "[2/p 3/i]" {
		t.Fatalf("C delivered %s after its leave, want [2/p 3/i]", got)
	}
	wantEmptyPage(ctx, t, c, g, 4)
	// 6. A adds C again: the pull after 4 starts at the new join.
	call(6, func() (GroupResult, error) { return a.GroupAdd(ctx, g, []string{uc}) })
	rc.messages(t, g, 3, 5*time.Second)
	send(7)
	rc.messages(t, g, 4, 5*time.Second)
	rb.messages(t, g, 7, 5*time.Second)

	eqStrings(t, "C", delivered(rc.all(), g), []string{"2/p", "3/i", "6/p", "7/i"})
	eqStrings(t, "A", delivered(ra.all(), g), []string{"4/i"})
	if got := heldSeqs(rb, g); got != "[1 2 3 4 5 6 7]" {
		t.Fatalf("B delivered seqs %s, want [1 2 3 4 5 6 7]", got)
	}
	e := convOf(t, c, g, 15*time.Second, func(e Conv) bool { return e.Active() && e.Join == 6 })
	if e.Left != 4 {
		t.Fatalf("C's entry %+v, want Left 4", e)
	}
}

func TestE2ERemovedWhileOfflineGetsTheNotice(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	gw := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	bs := &MemStore{}
	a, _ := st.device(ua, mobile, gw, nil)
	b, rb := st.device(ub, mobile, gw, func(cfg *Config) { cfg.Store = bs })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := a.GroupCreate(ctx, []string{ub})
	if err != nil {
		t.Fatal(err)
	}
	g := res.Conv
	rb.messages(t, g, 1, 5*time.Second)
	if _, err := a.Send(ctx, Outgoing{Conv: g, Body: []byte("m2")}); err != nil {
		t.Fatal(err)
	}
	rb.messages(t, g, 2, 5*time.Second)
	b.Close()
	if res, err := a.GroupRemove(ctx, g, ub); err != nil || res.Seq != 3 {
		t.Fatalf("GroupRemove = %+v, %v; want seq 3", res, err)
	}
	if _, err := a.Send(ctx, Outgoing{Conv: g, Body: []byte("m4")}); err != nil {
		t.Fatal(err)
	}

	b2, rb2 := st.device(ub, mobile, gw, func(cfg *Config) { cfg.Store = bs })
	rb2.synced(t, g, 15*time.Second)
	if e := convOf(t, b2, g, 15*time.Second, func(e Conv) bool { return e.Left == 3 }); e.Last != 3 || (e.Held != 2 && e.Held != 3) || e.Active() {
		t.Fatalf("B2's entry %+v; want Last 3, Left 3, Held 2 or 3, not active", e)
	}
	b2.Catchup(g) // the timed catch-up may get there first: either way once
	rb2.messages(t, g, 1, 5*time.Second)
	wantChange(t, change(t, rb2, g, 3), clientpb.GroupOp_GROUP_OP_REMOVE, ua, ub)
	time.Sleep(time.Second) // not a proof on a slow box
	// The removal notice comes by pull (3/p), or inline (3/i) if the REMOVE
	// notify reached B2 after it logged in. Either way it arrives once.
	if got := delivered(rb2.all(), g); len(got) != 1 || (got[0] != "3/p" && got[0] != "3/i") {
		t.Fatalf("B2 delivered %v, want one of [3/p] or [3/i]", got)
	}
	if e, _ := convHeld(b2, g); e.Held != 3 {
		t.Fatalf("B2's entry %+v, want Held 3", e)
	}
	p, err := b2.Pull(ctx, g, 0, 0)
	if err != nil || len(p.Msgs) != 3 || p.Msgs[0].Seq != 1 || p.Msgs[2].Seq != 3 {
		t.Fatalf("Pull after 0 = %v, %v; want seqs 1..3", p.Msgs, err)
	}
	wantEmptyPage(ctx, t, b2, g, 3)
}

func TestE2EGroupLimits(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	gw := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a, _ := st.device(ua, mobile, gw, nil)
	b, _ := st.device(ub, mobile, gw, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	wantCode := func(err error, code clientpb.MsgCode) {
		t.Helper()
		var me *MsgError
		if !errors.As(err, &me) || me.Code != code {
			t.Fatalf("error %v, want %v", err, code)
		}
	}
	uids := make([]string, 101)
	for i := range uids {
		uids[i] = fmt.Sprintf("u%d", i)
	}
	_, err := a.GroupCreate(ctx, uids)
	wantCode(err, clientpb.MsgCode_MSG_CODE_BAD_REQUEST)
	res, err := a.GroupCreate(ctx, []string{ub})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.GroupRemove(ctx, res.Conv, ua)
	wantCode(err, clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER)
}
