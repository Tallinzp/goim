package msg

import (
	"context"
	"errors"
	"testing"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// Review Focus 5: every op × cause series exists at 0 before the first retry.
func TestTxnRetriesStartAtZero(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	if n := testutil.CollectAndCount(m.TxnRetries); n != 8 {
		t.Fatalf("series = %d, want 8", n)
	}
	m.TxnRetry("send", "write_conflict")
	if v := testutil.ToFloat64(m.TxnRetries.WithLabelValues("send", "write_conflict")); v != 1 {
		t.Fatalf("send/write_conflict = %v", v)
	}
	if v := testutil.ToFloat64(m.TxnRetries.WithLabelValues("group", "dup_key")); v != 0 {
		t.Fatalf("group/dup_key = %v", v)
	}
}

// Decision 6: documents, by operation; a failure counts none.
func TestUconvWritesCountDocuments(t *testing.T) {
	uw := func(r *rig, op string) float64 { return testutil.ToFloat64(r.m.UconvWrites.WithLabelValues(op)) }

	t.Run("fanout", func(t *testing.T) {
		r := newRig(t, DefaultConfig(), &fakeMsgs{})
		a := caller("a")
		own(t, r.rdb, a)
		r.send(t, a, toUID("b"))
		r.svc.WaitFanOuts()
		if v := uw(r, "fanout"); v != 2 {
			t.Fatalf("fanout = %v, want 2", v)
		}
	})

	t.Run("change", func(t *testing.T) {
		a, b, c := caller(testredis.UID()), testredis.UID(), testredis.UID()
		ch := &clientpb.GroupChange{Op: clientpb.GroupOp_GROUP_OP_REMOVE, Actor: a.Uid, Uids: []string{b}}
		f := &fakeMsgs{group: func(context.Context, msgstore.GroupReq) (msgstore.GroupResult, error) {
			return msgstore.GroupResult{Conv: groupConv, Seq: 4, TS: 40, MVer: 3, Members: []string{a.Uid, c}, Change: ch}, nil
		}}
		r := newRig(t, DefaultConfig(), f)
		own(t, r.rdb, a)
		r.group(t, a, removeReq(groupConv, b))
		r.svc.WaitFanOuts()
		if v := uw(r, "change"); v != 3 {
			t.Fatalf("change = %v, want 3", v)
		}
	})

	t.Run("read", func(t *testing.T) {
		var ret error
		r := newRig(t, DefaultConfig(), &fakeMsgs{markRead: func(context.Context, msgstore.ReadReq) error { return ret }})
		a := caller("a")
		read := func() {
			if _, err := r.svc.Read(bg, &pb.ReadRequest{Caller: a, Req: &clientpb.ReadReq{Conv: "s:app:a:b", Seq: 3}}); err != nil {
				t.Fatal(err)
			}
		}
		read()
		ret = msgstore.ErrNotMember
		read()
		if v := uw(r, "read"); v != 1 {
			t.Fatalf("read = %v, want 1", v)
		}
	})

	t.Run("failed fanout", func(t *testing.T) {
		r := newRig(t, DefaultConfig(), &fakeMsgs{fanOut: func(context.Context, string, string, int64, []string) error {
			return errors.New("x")
		}})
		a := caller("a")
		own(t, r.rdb, a)
		r.send(t, a, toUID("b"))
		r.svc.WaitFanOuts()
		if v := uw(r, "fanout"); v != 0 {
			t.Fatalf("fanout = %v, want 0", v)
		}
	})
}
