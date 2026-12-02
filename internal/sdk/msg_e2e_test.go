package sdk

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/msg"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/store"
	"github.com/Tallinzp/goim/internal/testmongo"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus"
)

// The messaging end-to-end tests add msg on a real MongoDB to the stack.
// They run under make test-mongo-local and make test-local, and skip under
// make test.

// startMsg runs a msg server on a fresh test database and st.rdb, with
// OwnerTTL 50ms so a deleted sess field is seen at once (the 30s cache would
// hide it), and sets st.msgAddr. Call it before st.gateway. mod, if any,
// changes the msg config. It returns the msg registry, for the counters.
func (st *stack) startMsg(mod func(*msg.Config)) *prometheus.Registry {
	t := st.t
	t.Helper()
	ms := msgstore.New(testmongo.DB(t), msgstore.DefaultConfig())
	ctx, cancel := context.WithCancel(context.Background())
	if err := ms.EnsureIndexes(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	cfg := msg.DefaultConfig()
	cfg.OwnerTTL = 50 * time.Millisecond
	if mod != nil {
		mod(&cfg)
	}
	sc := msg.DefaultServerConfig()
	sc.GRPCAddr, sc.AdminAddr = "127.0.0.1:0", "127.0.0.1:0"
	reg := prometheus.NewRegistry()
	srv := msg.NewServer(msg.New(cfg, store.New(st.rdb, store.DefaultConfig()), ms, msg.NewMetrics(reg), st.dialGateway), sc, reg)
	if err := srv.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); srv.Stop() })
	st.msgAddr, _ = srv.Addrs()
	return reg
}

// counter reads the counter name{label=value} from reg (0 if absent).
func counter(t *testing.T, reg *prometheus.Registry, name, label, value string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// onlineAs starts an SDK client for uid through g and waits until it is online.
func (st *stack) onlineAs(uid string, g *gw) *Client {
	st.t.Helper()
	c, r := st.client(uid, &MemStore{}, []string{g.addr}, nil)
	c.Connect()
	r.next(st.t, EventOnline)
	return c
}

func TestE2ESendPullAndDedup(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a, b := st.onlineAs(ua, g), st.onlineAs(ub, g)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conv, err := msgstore.SingleConv("app", ua, ub)
	if err != nil {
		t.Fatal(err)
	}

	first, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m1", Body: []byte("hi")})
	if err != nil || first.Conv != conv || first.Seq != 1 || first.Cmid != "m1" {
		t.Fatalf("Send = %+v, %v; want %s seq 1", first, err, conv)
	}
	again, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m1", Body: []byte("hi")})
	if err != nil || again.Seq != 1 || again.Ts != first.Ts {
		t.Fatalf("resend = %+v, %v; want the first seq and ts (dedup)", again, err)
	}
	second, err := a.Send(ctx, Outgoing{Conv: conv, Cmid: "m2", Body: []byte("yo")})
	if err != nil || second.Seq != 2 {
		t.Fatalf("Send by conv = %+v, %v; want seq 2", second, err)
	}

	p, err := b.Pull(ctx, conv, 0, 10)
	if err != nil || len(p.Msgs) != 2 || p.More {
		t.Fatalf("Pull = %v, %v; want 2 messages, no more", p, err)
	}
	for i, body := range []string{"hi", "yo"} {
		m := p.Msgs[i]
		if m.Seq != int64(i+1) || m.From != ua || m.FromDev != a.DeviceID() ||
			m.Kind != clientpb.MsgKind_MSG_KIND_USER || string(m.Body) != body {
			t.Fatalf("message %d = %v, want seq %d from %s/%s, %q", i, m, i+1, ua, a.DeviceID(), body)
		}
	}
	if p, err := b.Pull(ctx, conv, 1, 10); err != nil || len(p.Msgs) != 1 || p.Msgs[0].Seq != 2 {
		t.Fatalf("Pull after 1 = %v, %v; want only seq 2", p, err)
	}
	c := st.onlineAs(testredis.UID(), g)
	_, err = c.Pull(ctx, conv, 0, 10)
	var me *MsgError
	if !errors.As(err, &me) || me.Code != clientpb.MsgCode_MSG_CODE_NOT_MEMBER {
		t.Fatalf("a stranger's Pull = %v, want NOT_MEMBER", err)
	}
}

func TestE2EOwnerMissingIsReconciledAndResent(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	reg := st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a := st.onlineAs(ua, g)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m1", Body: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	before, ok := st.field(ua)
	if !ok {
		t.Fatal("no session after login")
	}
	time.Sleep(100 * time.Millisecond) // past OwnerTTL
	if err := st.rdb.HDel(context.Background(), "sess:{"+ua+"}", "app:mobile").Err(); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	sent, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m3", Body: []byte("again")})
	took := time.Since(start)
	if err != nil || sent.Seq != 2 {
		t.Fatalf("Send = %+v, %v; want seq 2", sent, err)
	}
	if took < time.Second || took > 5*time.Second {
		t.Fatalf("Send took %v, want one retryable wait (1–5s)", took)
	}
	after, ok := st.field(ua)
	if !ok || after.ConnSeq != before.ConnSeq || after.DeviceID != before.DeviceID {
		t.Fatalf("stored %+v, %v; want it written back as %+v", after, ok, before)
	}
	if n := counter(t, reg, "goim_msg_sends_total", "code", "OWNER_MISSING"); n != 1 {
		t.Fatalf("msg OWNER_MISSING sends %v, want 1", n)
	}
	if n := counter(t, g.reg, "goim_gateway_owner_missing_reconciles_total", "result", "sent"); n != 1 {
		t.Fatalf("one-entry chunks sent %v, want 1", n)
	}
}

// Fence (c) end to end: a Logout right after an OWNER_MISSING is not undone
// by the one-entry chunk, whichever reaches Logic first.
func TestE2EOwnerMissingThenLogoutLeavesNoField(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua := testredis.UID()
	sc := st.script(g.addr, ua, "dev-a", 1) // a scripted client: nothing resends
	if err := st.rdb.HDel(context.Background(), "sess:{"+ua+"}", "app:mobile").Err(); err != nil {
		t.Fatal(err)
	}
	if err := sc.Send(clientpb.Cmd_CMD_SEND, 2, &clientpb.SendReq{ToUid: testredis.UID(), Cmid: "m4", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	f, err := sc.Recv(time.Now().Add(5 * time.Second))
	var ack clientpb.SendAck
	if err != nil || f.Cmd != clientpb.Cmd_CMD_SEND_ACK || f.Decode(&ack) != nil || ack.Code != clientpb.MsgCode_MSG_CODE_OWNER_MISSING {
		t.Fatalf("got %+v, %v; want SEND_ACK OWNER_MISSING", f, err)
	}
	// At once: the one-entry chunk is queued or in flight now.
	if err := sc.Send(clientpb.Cmd_CMD_LOGOUT, 3, nil); err != nil {
		t.Fatal(err)
	}
	if f, err := sc.Recv(time.Now().Add(5 * time.Second)); err != nil || f.Cmd != clientpb.Cmd_CMD_LOGOUT_RESP {
		t.Fatalf("got %+v, %v; want LOGOUT_RESP", f, err)
	}
	time.Sleep(2 * time.Second)
	if en, ok := st.field(ua); ok {
		t.Fatalf("session %+v stored after the Logout, want none", en)
	}
}

// onlineOn starts an SDK client for uid on platform p through g and waits
// until it is online.
func (st *stack) onlineOn(uid string, p clientpb.Platform, g *gw) *Client {
	st.t.Helper()
	name := map[clientpb.Platform]string{clientpb.Platform_PLATFORM_MOBILE: "mobile", clientpb.Platform_PLATFORM_PC: "pc"}[p]
	c, r := st.client(uid, &MemStore{}, []string{g.addr}, func(cfg *Config) {
		cfg.Platform = p
		cfg.Token = func(context.Context, bool) (string, error) {
			now := time.Now().UnixMilli()
			return auth.Sign(st.jwt, auth.Claims{UID: uid, AppID: "app", Platform: name, IatMs: now - 1000, ExpMs: now + 3_600_000})
		}
	})
	c.Connect()
	r.next(st.t, EventOnline)
	return c
}

// convOf syncs c until its index holds conv with ok(entry), for up to d.
func convOf(t *testing.T, c *Client, conv string, d time.Duration, ok func(Conv) bool) Conv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var last Conv
	for {
		for _, e := range c.Conversations() {
			if e.ID == conv {
				if last = e; ok(e) {
					return e
				}
			}
		}
		if _, err := c.Sync(ctx); err != nil {
			t.Fatalf("Sync: %v; last entry %+v", err, last)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no entry %s as wanted within %v; last %+v", conv, d, last)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestE2ESyncShowsEveryDeviceTheConversation(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	aMobile := st.onlineOn(ua, clientpb.Platform_PLATFORM_MOBILE, g)
	aPC := st.onlineOn(ua, clientpb.Platform_PLATFORM_PC, g)
	b := st.onlineOn(ub, clientpb.Platform_PLATFORM_MOBILE, g)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sent, err := aMobile.Send(ctx, Outgoing{ToUID: ub, Body: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	last := func(e Conv) bool { return e.Last == sent.Seq }
	for name, c := range map[string]*Client{"B": b, "A on pc": aPC, "A on mobile": aMobile} {
		if e := convOf(t, c, sent.Conv, 2*time.Second, last); !e.Active() {
			t.Fatalf("%s: entry %+v not active", name, e)
		}
	}
}

func TestE2EReadReachesTheOtherDevices(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a := st.onlineOn(ua, clientpb.Platform_PLATFORM_MOBILE, g)
	bMobile := st.onlineOn(ub, clientpb.Platform_PLATFORM_MOBILE, g)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sent, err := a.Send(ctx, Outgoing{ToUID: ub, Body: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	bMobile.MarkRead(sent.Conv, sent.Seq)
	bPC := st.onlineOn(ub, clientpb.Platform_PLATFORM_PC, g)
	convOf(t, bPC, sent.Conv, 3*time.Second, func(e Conv) bool { return e.Read == sent.Seq })
}

func TestE2ERepairFinishesAFanOut(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	reg := st.startMsg(func(c *msg.Config) {
		c.FanoutTimeout = time.Nanosecond // every live fan-out misses its deadline
		c.RepairEvery, c.RepairAge = 100*time.Millisecond, time.Millisecond
	})
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a := st.onlineAs(ua, g)
	b := st.onlineAs(ub, g)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sent, err := a.Send(ctx, Outgoing{ToUID: ub, Body: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	convOf(t, b, sent.Conv, 3*time.Second, func(e Conv) bool { return e.Last == sent.Seq })
	if n := counter(t, reg, "goim_msg_repaired_total", "result", "ok"); n < 1 {
		t.Fatalf("repaired{ok} = %v, want ≥ 1", n)
	}
	if n := counter(t, reg, "goim_msg_fanouts_total", "result", "ok"); n != 0 {
		t.Fatalf("fanouts{ok} = %v, want 0 (every live fan-out missed its deadline)", n)
	}
}

// A send reaches a scripted client of the other user as a NOTIFY frame:
// msg dials the gateway by name, the gateway serves Notify, the loop writes
// the frame through Noise. The SDK's handling of NOTIFY is plan 4b's.
func TestE2ENotifyReachesAScriptedClient(t *testing.T) {
	testmongo.Require(t)
	st := newStack(t)
	st.startMsg(nil)
	g := st.gateway(nil)
	ua, ub := testredis.UID(), testredis.UID()
	a := st.onlineAs(ua, g)
	b := st.script(g.addr, ub, "dev-b", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conv, err := msgstore.SingleConv("app", ua, ub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Send(ctx, Outgoing{ToUID: ub, Cmid: "m1", Body: []byte("hi")}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	f, err := b.Recv(deadline)
	if err != nil {
		t.Fatalf("no frame within 3s: %v", err)
	}
	if f.Cmd != clientpb.Cmd_CMD_NOTIFY || f.ReqID != 0 {
		t.Fatalf("frame = cmd %v req_id %d, want NOTIFY req_id 0", f.Cmd, f.ReqID)
	}
	var n clientpb.Notify
	if err := f.Decode(&n); err != nil {
		t.Fatal(err)
	}
	m := n.GetMsg()
	if n.Conv != conv || n.Seq != 1 || m == nil || m.Seq != 1 || m.From != ua || m.FromDev != a.DeviceID() ||
		m.Kind != clientpb.MsgKind_MSG_KIND_USER || string(m.Body) != "hi" {
		t.Fatalf("notify = %v, want %s seq 1 inline from %s/%s, \"hi\"", &n, conv, ua, a.DeviceID())
	}
	// The loop counts the entry after it queues the frame, so the client can
	// read the frame first.
	var c float64
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if c = counter(t, g.reg, "goim_gateway_notifies_total", "result", "inline"); c == 1 {
			break
		}
	}
	if c != 1 {
		t.Fatalf("notifies_total{inline} = %v, want 1", c)
	}
}
