package msg

import (
	"context"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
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
	res, err := ms.Sync(bg, msgstore.SyncReq{AppID: "app", UID: uid})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range res.Entries {
		if e.Conv == conv {
			return e.Last
		}
	}
	return 0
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
