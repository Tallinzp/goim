package msg

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const groupConv = "g:app:0123456789abcdef01234567"

func TestSendAckDoesNotWaitForFanOut(t *testing.T) {
	release := make(chan struct{})
	f := &fakeMsgs{fanOut: func(ctx context.Context, _, _ string, _ int64, _ []string) error {
		<-release
		return nil
	}}
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	own(t, r.rdb, a)
	done := make(chan *clientpb.SendAck, 1)
	go func() { done <- r.send(t, a, toUID("b")) }()
	select {
	case ack := <-done:
		if ack.Code != cOK {
			t.Fatalf("ack %v", ack)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("Send waited for the fan-out")
	}
	if _, _, marked := f.counts(); len(marked) != 0 {
		t.Fatalf("marked before the fan-out ended: %v", marked)
	}
	close(release)
	waitFor(t, time.Second, "MarkFanned", func() bool { _, _, m := f.counts(); return len(m) == 1 && m[0] == "s:app:a:b/1" })
	if got := testutil.ToFloat64(r.m.FanOuts.WithLabelValues("ok")); got != 1 {
		t.Fatalf("fanouts{ok} = %v", got)
	}
}

func TestFanOutDeadlineLeavesItToRepair(t *testing.T) {
	f := &fakeMsgs{fanOut: func(ctx context.Context, _, _ string, _ int64, _ []string) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	cfg := DefaultConfig()
	cfg.FanoutTimeout = 50 * time.Millisecond
	r := newRig(t, cfg, f)
	a := caller("a")
	own(t, r.rdb, a)
	r.send(t, a, toUID("b"))
	waitFor(t, time.Second, "fanouts{deadline}", func() bool {
		return testutil.ToFloat64(r.m.FanOuts.WithLabelValues("deadline")) == 1
	})
	if _, _, marked := f.counts(); len(marked) != 0 {
		t.Fatalf("marked after a deadline: %v", marked)
	}
}

// Review Focus 5: a burst while the store is slow.
func TestFanOutInflightIsBounded(t *testing.T) {
	release := make(chan struct{})
	f := &fakeMsgs{fanOut: func(ctx context.Context, _, _ string, _ int64, _ []string) error {
		<-release
		return nil
	}}
	cfg := DefaultConfig()
	cfg.FanoutInflight = 2
	r := newRig(t, cfg, f)
	t.Cleanup(func() { close(release) })
	a := caller("a")
	own(t, r.rdb, a)
	for i := 0; i < 5; i++ {
		if ack := r.send(t, a, toUID("b")); ack.Code != cOK {
			t.Fatalf("send %d: %v", i, ack)
		}
	}
	waitFor(t, time.Second, "2 fan-outs", func() bool { n, _, _ := f.counts(); return n == 2 })
	time.Sleep(20 * time.Millisecond)
	if n, _, _ := f.counts(); n != 2 {
		t.Fatalf("FanOut called %d times, want 2", n)
	}
	if got := testutil.ToFloat64(r.m.FanOuts.WithLabelValues("skipped")); got != 3 {
		t.Fatalf("fanouts{skipped} = %v, want 3", got)
	}
}

func TestDedupHitRedoesAnUnfinishedFanOut(t *testing.T) {
	res := msgstore.SendResult{Seq: 4, TS: 1, Dup: true, Fanned: false, Type: msgstore.TypeSingle}
	f := &fakeMsgs{}
	f.send = func(context.Context, msgstore.SendReq) (msgstore.SendResult, error) { return res, nil }
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	own(t, r.rdb, a)
	r.send(t, a, toUID("b"))
	waitFor(t, time.Second, "fan-out of the dedup hit", func() bool { n, m, _ := f.counts(); return n == 1 && m == 1 })
	f.mu.Lock()
	res.Fanned = true
	f.mu.Unlock()
	r.send(t, a, toUID("b"))
	r.svc.WaitFanOuts()
	if n, m, _ := f.counts(); n != 1 || m != 1 {
		t.Fatalf("a fanned dedup hit: FanOut %d, Members %d, want 1 and 1", n, m)
	}
}

func TestMemberCacheByMVer(t *testing.T) {
	mver := int64(3)
	f := &fakeMsgs{}
	f.send = func(context.Context, msgstore.SendReq) (msgstore.SendResult, error) {
		return msgstore.SendResult{Seq: 9, TS: 1, MVer: mver, Type: msgstore.TypeGroup}, nil
	}
	f.members = func(context.Context, string, int64) ([]string, int64, error) { return []string{"a", "b"}, mver, nil }
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	own(t, r.rdb, a)
	grp := func() {
		r.send(t, a, &clientpb.SendReq{Conv: groupConv, Cmid: toUID("x").Cmid})
		r.svc.WaitFanOuts()
	}
	grp()
	grp()
	if _, m, _ := f.counts(); m != 1 {
		t.Fatalf("Members called %d times at one mver, want 1", m)
	}
	if hit, miss := testutil.ToFloat64(r.m.MemberCache.WithLabelValues("hit")), testutil.ToFloat64(r.m.MemberCache.WithLabelValues("miss")); hit != 1 || miss != 1 {
		t.Fatalf("member_cache hit %v miss %v, want 1 and 1", hit, miss)
	}
	f.mu.Lock()
	mver = 4
	f.mu.Unlock()
	grp()
	if _, m, _ := f.counts(); m != 2 {
		t.Fatalf("Members called %d times after a new mver, want 2", m)
	}
	f.mu.Lock()
	f.send = nil // one-to-one
	f.mu.Unlock()
	r.send(t, a, toUID("b"))
	r.svc.WaitFanOuts()
	if _, m, _ := f.counts(); m != 3 {
		t.Fatalf("one-to-one: Members called %d times, want 3", m)
	}
	if n := testutil.CollectAndCount(r.m.MemberCache); n != 2 {
		t.Fatalf("member_cache series %d", n)
	}
	if got := testutil.ToFloat64(r.m.MemberCache.WithLabelValues("miss")); got != 2 {
		t.Fatalf("member_cache{miss} = %v after a one-to-one send, want 2", got)
	}
}

// syncLast returns uid's last of conv in a real store, 0 when absent.
func syncLast(t testing.TB, ms *msgstore.Store, uid, conv string) int64 {
	t.Helper()
	return syncEntry(t, ms, uid, conv).Last
}

// syncEntry returns uid's entry of conv in a real store, zero when absent.
func syncEntry(t testing.TB, ms *msgstore.Store, uid, conv string) msgstore.Entry {
	t.Helper()
	res, err := ms.Sync(bg, msgstore.SyncReq{AppID: "app", UID: uid})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range res.Entries {
		if e.Conv == conv {
			return e
		}
	}
	return msgstore.Entry{}
}

func TestRepairFinishesAnInterruptedFanOut(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RepairAge = time.Millisecond
	cfg.FanoutTimeout = time.Nanosecond // the live deadline does not bound Repair
	r := realRigWith(t, cfg)
	ms := r.msgs.(*msgstore.Store)
	a, b := testredis.UID(), testredis.UID()
	conv, _ := msgstore.SingleConv("app", a, b)
	// The pod died after the commit: the store has the message, no fan-out ran.
	res, err := ms.Send(bg, msgstore.SendReq{AppID: "app", From: a, FromDev: "d", Conv: conv, Cmid: "c1", Body: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if n := r.svc.repairOnce(bg); n != 1 {
		t.Fatalf("repairOnce = %d, want 1", n)
	}
	for _, u := range []string{a, b} {
		if got := syncLast(t, ms, u, conv); got != res.Seq {
			t.Errorf("%s: last %d, want %d", u, got, res.Seq)
		}
	}
	if n, _, err := ms.Backlog(bg); err != nil || n != 0 {
		t.Fatalf("Backlog after repair = %d %v", n, err)
	}
	if got := testutil.ToFloat64(r.m.Repaired.WithLabelValues("ok")); got != 1 {
		t.Fatalf("repaired{ok} = %v", got)
	}
	if n := r.svc.repairOnce(bg); n != 0 {
		t.Fatalf("second repairOnce = %d", n)
	}
}

func TestSendFansOutEndToEnd(t *testing.T) {
	r := realRig(t)
	ms := r.msgs.(*msgstore.Store)
	a, b := caller(testredis.UID()), testredis.UID()
	own(t, r.rdb, a)
	ack := r.send(t, a, toUID(b))
	if ack.Code != cOK {
		t.Fatalf("send %v", ack)
	}
	waitFor(t, 2*time.Second, "both entries and fanned", func() bool {
		n, _, _ := ms.Backlog(bg)
		return syncLast(t, ms, a.Uid, ack.Conv) == ack.Seq && syncLast(t, ms, b, ack.Conv) == ack.Seq && n == 0
	})
}

// pullSeqs pulls conv as c from after to the end and returns the seqs.
func pullSeqs(t testing.TB, r *rig, c *pb.Caller, conv string, after int64) []int64 {
	t.Helper()
	var seqs []int64
	for {
		resp := r.pull(t, c, &clientpb.PullReq{Conv: conv, AfterSeq: after})
		if resp.Code != cOK {
			t.Fatalf("pull after %d: %v", after, resp.Code)
		}
		for _, m := range resp.Msgs {
			seqs = append(seqs, m.Seq)
			after = m.Seq
		}
		if !resp.More {
			return seqs
		}
	}
}

func TestGroupLifecycleThroughTheService(t *testing.T) {
	r := realRig(t)
	ms := r.msgs.(*msgstore.Store)
	a, b, c, d := caller(testredis.UID()), caller(testredis.UID()), caller(testredis.UID()), caller(testredis.UID())
	own(t, r.rdb, a)
	own(t, r.rdb, b)
	cr := r.group(t, a, createReq("k1", b.Uid, c.Uid))
	if cr.Code != cOK || cr.Seq != 1 {
		t.Fatalf("create: %v", cr)
	}
	g := cr.Conv
	if resp := r.group(t, b, addReq(g, d.Uid)); resp.Code != cOK || resp.Seq != 2 {
		t.Fatalf("add: %v", resp)
	}
	if resp := r.group(t, a, removeReq(g, c.Uid)); resp.Code != cOK || resp.Seq != 3 {
		t.Fatalf("remove: %v", resp)
	}
	r.svc.WaitFanOuts()
	if n, _, err := ms.Backlog(bg); err != nil || n != 0 {
		t.Fatalf("Backlog = %d %v", n, err)
	}
	for _, x := range []struct {
		uid              string
		join, left, last int64
		active           bool
	}{{a.Uid, 1, 0, 3, true}, {b.Uid, 1, 0, 3, true}, {d.Uid, 2, 0, 3, true}, {c.Uid, 1, 3, 3, false}} {
		e := syncEntry(t, ms, x.uid, g)
		if e.Join != x.join || e.Left != x.left || e.Last != x.last || e.Active() != x.active {
			t.Errorf("entry of %s: %+v, want join %d left %d last %d active %v", x.uid, e, x.join, x.left, x.last, x.active)
		}
	}
	if got := pullSeqs(t, r, c, g, 0); fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("c pulls %v, want [1 2 3]", got)
	}
	// Past its left a former member gets an empty page (spec Pull, 39700c5).
	if resp := r.pull(t, c, &clientpb.PullReq{Conv: g, AfterSeq: 3}); resp.Code != cOK || len(resp.Msgs) != 0 || resp.More {
		t.Fatalf("c pulls after 3: %v", resp)
	}
	ack, err := r.svc.Read(bg, &pb.ReadRequest{Caller: c, Req: &clientpb.ReadReq{Conv: g, Seq: 3}})
	if err != nil || ack.Code != clientpb.MsgCode_MSG_CODE_NOT_MEMBER {
		t.Fatalf("c reads: %v %v", ack, err)
	}
}

// Spec Verification: a user added during sends gets every message from its
// join on, and none before it.
func TestAddDuringSendsGetsEveryMessageFromJoin(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FanoutTimeout = 10 * time.Second // -race on 2 cores: no deadline left to Repair
	r := realRigWith(t, cfg)
	ms := r.msgs.(*msgstore.Store)
	a, b, d := caller(testredis.UID()), caller(testredis.UID()), caller(testredis.UID())
	own(t, r.rdb, a)
	own(t, r.rdb, b)
	cr := r.group(t, a, createReq("k1", b.Uid))
	if cr.Code != cOK {
		t.Fatalf("create: %v", cr)
	}
	g := cr.Conv
	const per = 30
	tenth := make(chan struct{})
	var mu sync.Mutex
	last := int64(0)
	var wg sync.WaitGroup
	for _, c := range []*pb.Caller{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range per {
				ack, err := r.svc.Send(bg, sendReq(c, &clientpb.SendReq{Conv: g, Cmid: fmt.Sprint("m", i), Body: []byte("x")}))
				if err != nil || ack.Code != cOK {
					t.Errorf("send %d of %s: %v %v", i, c.Uid, ack, err)
					return
				}
				mu.Lock()
				last = max(last, ack.Seq)
				mu.Unlock()
				if c == a && i == 9 {
					close(tenth)
				}
			}
		}()
	}
	<-tenth
	add := r.group(t, a, addReq(g, d.Uid))
	if add.Code != cOK || add.Seq == 0 {
		t.Fatalf("add: %v", add)
	}
	wg.Wait()
	r.svc.WaitFanOuts()
	j, n := add.Seq, max(last, add.Seq)
	t.Logf("d joined at %d of %d", j, n)
	got := pullSeqs(t, r, d, g, 0)
	if len(got) != int(n-j+1) {
		t.Fatalf("d pulls %d messages %v, want %d..%d", len(got), got, j, n)
	}
	for i, s := range got {
		if s != j+int64(i) {
			t.Fatalf("d pulls %v, want %d..%d consecutive", got, j, n)
		}
	}
	if e := syncEntry(t, ms, d.Uid, g); e.Last != n || e.Join != j {
		t.Fatalf("d's entry %+v, want join %d last %d", e, j, n)
	}
}

func TestRepairFinishesAMembershipChange(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RepairAge = time.Millisecond
	r := realRigWith(t, cfg)
	ms := r.msgs.(*msgstore.Store)
	a, b, c := testredis.UID(), testredis.UID(), testredis.UID()
	// The pod died after each commit: both system messages wait for Repair.
	cr, err := ms.Group(bg, msgstore.GroupReq{AppID: "app", Actor: a, ActorDev: "d", Op: clientpb.GroupOp_GROUP_OP_CREATE,
		UIDs: []string{b, c}, Cmid: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	rm, err := ms.Group(bg, msgstore.GroupReq{AppID: "app", Actor: a, ActorDev: "d", Op: clientpb.GroupOp_GROUP_OP_REMOVE,
		Conv: cr.Conv, UIDs: []string{c}})
	if err != nil || rm.Seq != 2 {
		t.Fatalf("remove: %+v %v", rm, err)
	}
	time.Sleep(5 * time.Millisecond)
	if n := r.svc.repairOnce(bg); n != 2 {
		t.Fatalf("repairOnce = %d, want 2 (the create and the remove)", n)
	}
	if e := syncEntry(t, ms, c, cr.Conv); e.Join != 1 || e.Left != 2 || e.Last != 2 || e.Active() {
		t.Errorf("removed user's entry %+v, want join 1 left 2 last 2, not active", e)
	}
	for _, u := range []string{a, b} {
		if e := syncEntry(t, ms, u, cr.Conv); e.Last != 2 || !e.Active() {
			t.Errorf("%s: entry %+v, want last 2, active", u, e)
		}
	}
	if n, _, err := ms.Backlog(bg); err != nil || n != 0 {
		t.Fatalf("Backlog after repair = %d %v", n, err)
	}
	if got := testutil.ToFloat64(r.m.Repaired.WithLabelValues("ok")); got != 2 {
		t.Fatalf("repaired{ok} = %v, want 2", got)
	}
}
