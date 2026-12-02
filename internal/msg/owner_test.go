package msg

import (
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const (
	cOK      = clientpb.MsgCode_MSG_CODE_OK
	cNotOwn  = clientpb.MsgCode_MSG_CODE_NOT_OWNER
	cMissing = clientpb.MsgCode_MSG_CODE_OWNER_MISSING
	cBad     = clientpb.MsgCode_MSG_CODE_BAD_REQUEST
	cUnavail = clientpb.MsgCode_MSG_CODE_UNAVAILABLE
)

func TestOwnerChecks(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	a, other := caller(testredis.UID()), caller("")
	if got := r.send(t, a, toUID("zz")).Code; got != cMissing {
		t.Fatalf("no field: %v", got)
	}
	other.Uid = a.Uid
	own(t, r.rdb, other)
	if got := r.send(t, a, toUID("zz")).Code; got != cNotOwn {
		t.Fatalf("another connection: %v", got)
	}
	own(t, r.rdb, a)
	if got := r.send(t, a, toUID("zz")).Code; got != cOK {
		t.Fatalf("own field: %v", got)
	}
	e := New(DefaultConfig(), errOwners{}, &fakeMsgs{}, NewMetrics(prometheus.NewRegistry()), nil)
	ack, err := e.Send(bg, sendReq(caller(testredis.UID()), toUID("zz")))
	if err != nil || ack.Code != cUnavail {
		t.Fatalf("Redis error: %v %v", ack, err)
	}
}

func TestOwnerCacheHitSkipsRedis(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	r.send(t, a, toUID("zz"))
	r.send(t, a, toUID("zz"))
	if n := r.owners.n.Load(); n != 1 {
		t.Fatalf("SlotOwner calls = %d, want 1", n)
	}
	if hit := testutil.ToFloat64(r.m.OwnerCache.WithLabelValues("hit")); hit != 1 {
		t.Fatalf("cache hits = %v", hit)
	}
	r.clk.move(30 * time.Second)
	r.send(t, a, toUID("zz"))
	if n := r.owners.n.Load(); n != 2 {
		t.Fatalf("after 30s SlotOwner calls = %d, want 2", n)
	}
}

// Review Focus 3: a cache entry for another connection means "read Redis".
func TestCachedOtherOwnerReadsRedis(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	a := caller(testredis.UID())
	b := caller(a.Uid)
	own(t, r.rdb, a)
	r.send(t, a, toUID("zz"))
	own(t, r.rdb, b)
	if got := r.send(t, b, toUID("zz")).Code; got != cOK || r.owners.n.Load() != 2 {
		t.Fatalf("B: %v, calls %d", got, r.owners.n.Load())
	}
	if got := r.send(t, a, toUID("zz")).Code; got != cNotOwn || r.owners.n.Load() != 3 {
		t.Fatalf("A after B: %v, calls %d", got, r.owners.n.Load())
	}
}

// Review Focus 4: negative results are never cached.
func TestOwnerMissingIsNotCached(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	a := caller(testredis.UID())
	if got := r.send(t, a, toUID("zz")).Code; got != cMissing {
		t.Fatalf("missing: %v", got)
	}
	own(t, r.rdb, a)
	if got := r.send(t, a, toUID("zz")).Code; got != cOK {
		t.Fatalf("restored: %v", got)
	}
	b := caller(testredis.UID())
	other := caller(b.Uid)
	own(t, r.rdb, other)
	if got := r.send(t, b, toUID("zz")).Code; got != cNotOwn {
		t.Fatalf("not owner: %v", got)
	}
	own(t, r.rdb, b)
	if got := r.send(t, b, toUID("zz")).Code; got != cOK {
		t.Fatalf("owner now: %v", got)
	}
}

func TestOwnerCacheIsBounded(t *testing.T) {
	cfg := DefaultConfig()
	cfg.OwnerCacheMax = 2
	r := newRig(t, cfg, &fakeMsgs{})
	cs := []*pb.Caller{caller(testredis.UID()), caller(testredis.UID()), caller(testredis.UID())}
	for _, c := range cs {
		own(t, r.rdb, c)
		if got := r.send(t, c, toUID("zz")).Code; got != cOK {
			t.Fatalf("send: %v", got)
		}
	}
	r.send(t, cs[2], toUID("zz"))
	if n := r.owners.n.Load(); n != 4 {
		t.Fatalf("third owner was cached: calls %d, want 4", n)
	}
	r.clk.move(31 * time.Second)
	r.svc.cache.sweep(r.clk.now())
	if n := r.svc.cache.len(); n != 0 {
		t.Fatalf("after sweep %d entries", n)
	}
}
