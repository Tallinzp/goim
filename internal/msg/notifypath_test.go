package msg

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// ownAs writes one session field of uid: the (appid, p) slot held by conn
// on gw at epoch.
func ownAs(t testing.TB, rdb redis.UniversalClient, uid, appid string, p session.Platform, gw string, epoch, conn uint64) {
	t.Helper()
	f, err := session.SlotField(appid, p)
	if err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(bg, "sess:{"+uid+"}", f, session.Owner(gw, epoch, conn)+"|dev|1|1|1").Err(); err != nil {
		t.Fatal(err)
	}
}

// notifyRig is a rig whose notify step dials fake gateways gw-1 and gw-2.
type notifyRig struct {
	*rig
	g1, g2 *fakeGateway
}

func newNotifyRig(t *testing.T, cfg Config, msgs Messages) *notifyRig {
	t.Helper()
	g1, g2 := &fakeGateway{}, &fakeGateway{}
	dial, _ := staticDial(map[string]string{"gw-1": startGateway(t, g1), "gw-2": startGateway(t, g2)})
	return &notifyRig{rig: newRigWith(t, cfg, msgs, dial), g1: g1, g2: g2}
}

func members(uids ...string) func(context.Context, string, int64) ([]string, int64, error) {
	return func(context.Context, string, int64) ([]string, int64, error) { return uids, 0, nil }
}

// blockSess makes SessOwners wait up to d (or its ctx), then return nothing.
func blockSess(d time.Duration) func(context.Context, string, []string) ([][]string, int) {
	return func(ctx context.Context, _ string, uids []string) ([][]string, int) {
		select {
		case <-time.After(d):
		case <-ctx.Done():
		}
		return make([][]string, len(uids)), 0
	}
}

var sconv, _ = msgstore.SingleConv("app", "a", "b")

func fanOutsOK(r *rig) float64  { return testutil.ToFloat64(r.m.FanOuts.WithLabelValues("ok")) }
func skippedFan(r *rig) float64 { return testutil.ToFloat64(r.m.FanOuts.WithLabelValues("skipped")) }
func notifyMsgs(r *rig, res string) float64 {
	return testutil.ToFloat64(r.m.NotifyMsgs.WithLabelValues(res))
}

func TestNotifyTargetsSameAppIDExceptTheSender(t *testing.T) {
	a, b := caller(testredis.UID()), testredis.UID()
	f := &fakeMsgs{members: members(a.Uid, b)}
	r := newNotifyRig(t, notifyCfg(nil), f)
	own(t, r.rdb, a)
	ownAs(t, r.rdb, a.Uid, "app", session.PC, "gw-1", 7, 900)
	ownAs(t, r.rdb, a.Uid, "app2", session.Mobile, "gw-1", 7, 901)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	req := &clientpb.SendReq{ToUid: b, Cmid: "c1", Body: []byte("hi")}
	ack := r.send(t, a, req)
	waitFor(t, 3*time.Second, "both gateways notified", func() bool { return r.g1.entryCount() == 1 && r.g2.entryCount() == 1 })
	time.Sleep(100 * time.Millisecond)
	if r.g1.entryCount() != 1 || r.g2.entryCount() != 1 {
		t.Fatalf("entries gw-1 %d gw-2 %d, want 1 and 1", r.g1.entryCount(), r.g2.entryCount())
	}
	want := &pb.NotifyMsg{Conv: ack.Conv, Seq: ack.Seq, Ts: ack.Ts, Msg: &clientpb.Message{Seq: ack.Seq, From: a.Uid,
		FromDev: a.DeviceId, Cmid: "c1", Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: ack.Ts, Body: []byte("hi")}}
	for _, c := range []struct {
		g    *fakeGateway
		conn uint64
		uid  string
	}{{r.g1, 900, a.Uid}, {r.g2, 5, b}} {
		req := c.g.requests()[0]
		e := req.Entries[0]
		if e.ConnId != c.conn || e.Uid != c.uid || !proto.Equal(req.Msgs[e.Msg], want) {
			t.Fatalf("entry %+v msg %v, want conn %d uid %s msg %v", e, req.Msgs[e.Msg], c.conn, c.uid, want)
		}
	}
}

func TestInlineLimit(t *testing.T) {
	a, b := caller(testredis.UID()), testredis.UID()
	r := newNotifyRig(t, notifyCfg(nil), &fakeMsgs{members: members(a.Uid, b)})
	own(t, r.rdb, a)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	size := func(n int) int {
		return proto.Size(&clientpb.Message{From: a.Uid, FromDev: a.DeviceId, Cmid: "c1", Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: 1000, Body: make([]byte, n)})
	}
	n := 0
	for size(n) < 1024 {
		n++
	}
	if size(n) != 1024 {
		t.Fatalf("no body gives 1024 bytes: %d", size(n))
	}
	r.send(t, a, &clientpb.SendReq{ToUid: b, Cmid: "c1", Body: make([]byte, n)})
	waitFor(t, 3*time.Second, "first notify", func() bool { return r.g2.entryCount() == 1 })
	r.send(t, a, &clientpb.SendReq{ToUid: b, Cmid: "c1", Body: make([]byte, n+1)})
	waitFor(t, 3*time.Second, "second notify", func() bool { return r.g2.entryCount() == 2 })
	reqs := r.g2.requests()
	if reqs[0].Msgs[0].Msg == nil || reqs[1].Msgs[0].Msg != nil {
		t.Fatalf("inline: first %v, second %v; want set then nil", reqs[0].Msgs[0].Msg, reqs[1].Msgs[0].Msg)
	}
	if notifyMsgs(r.rig, "inline") != 1 || notifyMsgs(r.rig, "plain") != 1 {
		t.Fatalf("notify_msgs inline %v plain %v, want 1 and 1", notifyMsgs(r.rig, "inline"), notifyMsgs(r.rig, "plain"))
	}
}

func TestSlowSessReadsDoNotHoldFanOuts(t *testing.T) {
	cfg := notifyCfg(func(c *Config) { c.FanoutInflight = 1; c.NotifyReadTimeout = 3 * time.Second })
	f := &fakeMsgs{}
	r := newNotifyRig(t, cfg, f)
	r.owners.sess = blockSess(2 * time.Second)
	a := caller("a")
	own(t, r.rdb, a)
	r.send(t, a, toUID("b"))
	// The token is released before ok is counted.
	waitFor(t, 2*time.Second, "first fan-out ok", func() bool { return fanOutsOK(r.rig) == 1 })
	r.send(t, a, toUID("b"))
	waitFor(t, 2*time.Second, "second fan-out ok", func() bool { return fanOutsOK(r.rig) == 2 })
	if skippedFan(r.rig) != 0 {
		t.Fatalf("fanouts skipped %v, want 0", skippedFan(r.rig))
	}
	var n atomic.Int64
	f.claim = func() (msgstore.Unfanned, bool, error) {
		if n.Add(1) > 3 {
			return msgstore.Unfanned{}, false, nil
		}
		return msgstore.Unfanned{Conv: sconv, Seq: n.Load()}, true, nil
	}
	start := time.Now()
	if got := r.svc.repairOnce(bg); got != 3 {
		t.Fatalf("repairOnce = %d, want 3", got)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("repairOnce took %v behind slow sess reads", d)
	}
}

func TestNotifyInflightIsBounded(t *testing.T) {
	cfg := notifyCfg(func(c *Config) { c.NotifyInflight = 1; c.NotifyReadTimeout = 3 * time.Second })
	r := newNotifyRig(t, cfg, &fakeMsgs{})
	r.owners.sess = blockSess(2 * time.Second)
	a := caller("a")
	own(t, r.rdb, a)
	r.send(t, a, toUID("b"))
	waitFor(t, 2*time.Second, "first notify reads sess", func() bool { return r.owners.sessN.Load() == 1 })
	r.send(t, a, toUID("b"))
	waitFor(t, 2*time.Second, "both fan-outs ok", func() bool { return fanOutsOK(r.rig) == 2 })
	waitFor(t, 2*time.Second, "one notify skipped", func() bool { return notifyMsgs(r.rig, "skipped") == 1 })
	if r.owners.sessN.Load() != 1 {
		t.Fatalf("SessOwners called %d times, want 1", r.owners.sessN.Load())
	}
}

func TestNoNotifyBeforeOrWithoutAFanOut(t *testing.T) {
	a, b := caller(testredis.UID()), testredis.UID()
	f := &fakeMsgs{members: members(a.Uid, b), fanOut: func(context.Context, string, string, int64, []string) error {
		return context.DeadlineExceeded
	}}
	r := newNotifyRig(t, notifyCfg(nil), f)
	own(t, r.rdb, a)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	r.send(t, a, toUID(b))
	time.Sleep(300 * time.Millisecond)
	if r.g2.entryCount() != 0 || r.owners.sessN.Load() != 0 {
		t.Fatalf("a failed fan-out notified: entries %d, SessOwners %d", r.g2.entryCount(), r.owners.sessN.Load())
	}

	f.mu.Lock()
	f.fanOut = nil
	f.mu.Unlock()
	var marked atomic.Value
	r.g2.onNotify = func(*pb.NotifyRequest) { _, _, m := f.counts(); marked.Store(m) }
	ack := r.send(t, a, toUID(b))
	waitFor(t, 3*time.Second, "notify after a good fan-out", func() bool { return r.g2.entryCount() == 1 })
	m, _ := marked.Load().([]string)
	if len(m) != 1 || m[0] != ack.Conv+"/1" {
		t.Fatalf("marked at notify time = %v, want [%s/1]", m, ack.Conv)
	}
}

func TestDedupRedoNotifiesPlain(t *testing.T) {
	a, b := caller(testredis.UID()), testredis.UID()
	f := &fakeMsgs{members: members(a.Uid, b), send: func(context.Context, msgstore.SendReq) (msgstore.SendResult, error) {
		return msgstore.SendResult{Seq: 4, TS: 1000, Dup: true, Fanned: false, Type: msgstore.TypeSingle}, nil
	}}
	r := newNotifyRig(t, notifyCfg(nil), f)
	own(t, r.rdb, a)
	// a's second device shares gw-1/7 with the sending connection.
	ownAs(t, r.rdb, a.Uid, "app", session.PC, "gw-1", 7, 900)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	r.send(t, a, toUID(b))
	waitFor(t, 3*time.Second, "notify", func() bool { return r.g1.entryCount() >= 1 && r.g2.entryCount() == 1 })
	req := r.g2.requests()[0]
	if m := req.Msgs[req.Entries[0].Msg]; m.Msg != nil || m.Ts != 0 || m.Seq != 4 {
		t.Fatalf("dedup redo notify %v, want plain with ts 0", m)
	}
	time.Sleep(100 * time.Millisecond)
	var conns []uint64
	for _, q := range r.g1.requests() {
		for _, e := range q.Entries {
			conns = append(conns, e.ConnId)
		}
	}
	if len(conns) != 1 || conns[0] != 900 {
		t.Fatalf("gw-1 conns %v, want only [900]: the sending connection is excluded", conns)
	}
}

func TestSessReadFailureSkipsOnlyThatUser(t *testing.T) {
	a, b, c := caller(testredis.UID()), testredis.UID(), testredis.UID()
	r := newNotifyRig(t, notifyCfg(nil), &fakeMsgs{members: members(a.Uid, b, c)})
	own(t, r.rdb, a)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	ownAs(t, r.rdb, c, "app", session.Mobile, "gw-2", 3, 6)
	real := r.owners.Owners
	r.owners.sess = func(ctx context.Context, appid string, uids []string) ([][]string, int) {
		o, failed := real.SessOwners(ctx, appid, uids)
		for i, u := range uids {
			if u == b {
				o[i], failed = nil, failed+1
			}
		}
		return o, failed
	}
	r.send(t, a, toUID(b))
	waitFor(t, 3*time.Second, "c notified", func() bool { return r.g2.entryCount() == 1 })
	time.Sleep(100 * time.Millisecond)
	if e := r.g2.requests()[0].Entries; len(e) != 1 || e[0].Uid != c || r.g2.entryCount() != 1 {
		t.Fatalf("entries %v, want only c", e)
	}
	if got := testutil.ToFloat64(r.m.NotifySessErrors); got != 1 {
		t.Fatalf("notify_sess_errors_total = %v, want 1", got)
	}
}

func TestNotifyOffWithoutDial(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	a := caller("a")
	own(t, r.rdb, a)
	r.send(t, a, toUID("b"))
	r.svc.WaitFanOuts()
	if fanOutsOK(r) != 1 || r.owners.sessN.Load() != 0 {
		t.Fatalf("fan-outs ok %v, SessOwners calls %d; want 1 and 0", fanOutsOK(r), r.owners.sessN.Load())
	}
}

func TestStopFanOutsSkipsLaterStarts(t *testing.T) {
	f := &fakeMsgs{}
	r := newNotifyRig(t, notifyCfg(nil), f)
	var done atomic.Bool
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				r.svc.startFanOut("app", sconv, 1, 0, nil, notice{})
				time.Sleep(time.Millisecond)
			}
		}()
	}
	time.Sleep(30 * time.Millisecond)
	r.svc.stopFanOuts()
	fanOuts, _, _ := f.counts()
	skipped := skippedFan(r.rig)
	time.Sleep(30 * time.Millisecond)
	done.Store(true)
	wg.Wait()
	if after, _, _ := f.counts(); after != fanOuts {
		t.Fatalf("FanOut ran %d times after stopFanOuts returned", after-fanOuts)
	}
	if skippedFan(r.rig) <= skipped {
		t.Fatal("starts after stopFanOuts were not counted skipped")
	}
	// stopFanOuts does not stop the notify step; stopNotifies does.
	before := notifyMsgs(r.rig, "skipped")
	r.svc.stopNotifies()
	r.svc.startNotify("app", sconv, 1, []string{"a"}, notice{})
	if got := notifyMsgs(r.rig, "skipped"); got != before+1 {
		t.Fatalf("notify skipped = %v after stop, want %v", got, before+1)
	}
}

func TestRepairNotifiesPlain(t *testing.T) {
	cfg := notifyCfg(func(c *Config) { c.RepairAge = time.Millisecond })
	g1, g2 := &fakeGateway{}, &fakeGateway{}
	dial, _ := staticDial(map[string]string{"gw-1": startGateway(t, g1), "gw-2": startGateway(t, g2)})
	r := realRigDial(t, cfg, dial)
	ms := r.msgs.(*msgstore.Store)
	a, b := testredis.UID(), testredis.UID()
	conv, _ := msgstore.SingleConv("app", a, b)
	res, err := ms.Send(bg, msgstore.SendReq{AppID: "app", From: a, FromDev: "d", Conv: conv, Cmid: "c1", Body: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	ownAs(t, r.rdb, a, "app", session.Mobile, "gw-1", 7, 11)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	time.Sleep(5 * time.Millisecond)
	if n := r.svc.repairOnce(bg); n != 1 {
		t.Fatalf("repairOnce = %d, want 1", n)
	}
	waitFor(t, 3*time.Second, "both notified", func() bool { return g1.entryCount() == 1 && g2.entryCount() == 1 })
	req := g2.requests()[0]
	m := req.Msgs[req.Entries[0].Msg]
	if m.Conv != conv || m.Seq != res.Seq || m.Msg != nil || m.Ts != 0 {
		t.Fatalf("repair notify %v, want plain, ts 0", m)
	}
}

func TestSendNotifiesAfterTheIndex(t *testing.T) {
	g := &fakeGateway{}
	dial, _ := staticDial(map[string]string{"gw-2": startGateway(t, g)})
	r := realRigDial(t, notifyCfg(nil), dial)
	ms := r.msgs.(*msgstore.Store)
	a, b := caller(testredis.UID()), testredis.UID()
	own(t, r.rdb, a)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	conv, _ := msgstore.SingleConv("app", a.Uid, b)
	var last atomic.Int64
	g.onNotify = func(*pb.NotifyRequest) { last.Store(syncLast(t, ms, b, conv)) }
	ack := r.send(t, a, toUID(b))
	waitFor(t, 3*time.Second, "notify", func() bool { return g.entryCount() == 1 })
	waitFor(t, time.Second, "index read", func() bool { return last.Load() != 0 })
	if last.Load() != ack.Seq {
		t.Fatalf("b's uconv last = %d at notify time, want %d", last.Load(), ack.Seq)
	}
}

func TestStopStillNotifiesRunningFanOuts(t *testing.T) {
	a, b := caller(testredis.UID()), testredis.UID()
	f := &fakeMsgs{members: members(a.Uid, b), fanOut: func(context.Context, string, string, int64, []string) error {
		time.Sleep(200 * time.Millisecond)
		return nil
	}}
	// A long linger: the entry is still queued when the notifier closes.
	r := newNotifyRig(t, notifyCfg(func(c *Config) { c.NotifyLinger = 500 * time.Millisecond }), f)
	own(t, r.rdb, a)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	r.send(t, a, toUID(b))
	r.svc.stopFanOuts()
	r.svc.stopNotifies()
	if n := r.g2.entryCount(); n != 1 {
		t.Fatalf("gw-2 entries after stop = %d, want 1", n)
	}
	if s := notifyMsgs(r.rig, "skipped"); s != 0 {
		t.Fatalf("notify_msgs skipped = %v, want 0", s)
	}
}
