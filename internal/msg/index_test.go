package msg

import (
	"context"
	"errors"
	"testing"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSyncRPC(t *testing.T) {
	r := realRig(t)
	ms := r.msgs.(*msgstore.Store)
	a, b := caller(testredis.UID()), testredis.UID()
	conv, _ := msgstore.SingleConv("app", a.Uid, b)
	if err := ms.FanOut(bg, "app", conv, 5, []string{a.Uid}); err != nil {
		t.Fatal(err)
	}
	resp, err := r.svc.Sync(bg, &pb.SyncRequest{Caller: a, Req: &clientpb.SyncReq{}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Code != cOK || len(resp.Entries) != 1 || resp.Entries[0].Conv != conv || resp.Entries[0].Last != 5 ||
		resp.Entries[0].V < 1 || resp.Ver < 1 || resp.More {
		t.Fatalf("sync: %v", resp)
	}
	if got := testutil.ToFloat64(r.m.Syncs.WithLabelValues("OK")); got != 1 {
		t.Fatalf("syncs{OK} = %v", got)
	}
	if n := testutil.CollectAndCount(r.m.SyncEntries); n != 1 {
		t.Fatalf("sync_entries series %d", n)
	}
	again, err := r.svc.Sync(bg, &pb.SyncRequest{Caller: a, Req: &clientpb.SyncReq{Ver: resp.Ver}})
	if err != nil || again.Code != cOK || len(again.Entries) != 0 || again.Ver != resp.Ver {
		t.Fatalf("sync at ver: %v %v", again, err)
	}
}

func TestSyncAndReadRejectBadCallers(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	bad := caller("a:b")
	for name, c := range map[string]*pb.Caller{"nil": nil, "bad uid": bad} {
		if _, err := r.svc.Sync(bg, &pb.SyncRequest{Caller: c, Req: &clientpb.SyncReq{}}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("sync %s: %v", name, err)
		}
		if _, err := r.svc.Read(bg, &pb.ReadRequest{Caller: c, Req: &clientpb.ReadReq{Conv: "s:app:a:b", Seq: 1}}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("read %s: %v", name, err)
		}
	}
}

func TestReadRPC(t *testing.T) {
	var ret error
	var got msgstore.ReadReq
	f := &fakeMsgs{markRead: func(_ context.Context, r msgstore.ReadReq) error { got = r; return ret }}
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	for _, tc := range []struct {
		err  error
		want clientpb.MsgCode
	}{
		{nil, cOK},
		{msgstore.ErrNotMember, clientpb.MsgCode_MSG_CODE_NOT_MEMBER},
		{msgstore.ErrBadRequest, cBad},
		{errors.New("mongo down"), clientpb.MsgCode_MSG_CODE_UNAVAILABLE},
	} {
		ret = tc.err
		ack, err := r.svc.Read(bg, &pb.ReadRequest{Caller: a, Req: &clientpb.ReadReq{Conv: "s:app:a:b", Seq: 3}})
		if err != nil || ack.Code != tc.want {
			t.Errorf("%v: %v %v, want %v", tc.err, ack, err, tc.want)
		}
		if got != (msgstore.ReadReq{AppID: "app", UID: "a", Conv: "s:app:a:b", Seq: 3}) {
			t.Errorf("store saw %+v", got)
		}
		if n := testutil.ToFloat64(r.m.Reads.WithLabelValues(codeLabel(tc.want))); n != 1 {
			t.Errorf("reads{%s} = %v", codeLabel(tc.want), n)
		}
	}
}
