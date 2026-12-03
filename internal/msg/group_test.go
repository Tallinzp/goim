package msg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func groupsTotal(r *rig, op string, c clientpb.MsgCode) float64 {
	return testutil.ToFloat64(r.m.Groups.WithLabelValues(op, codeLabel(c)))
}

func createReq(cmid string, uids ...string) *pb.GroupRequest {
	return &pb.GroupRequest{Op: &pb.GroupRequest_Create{Create: &clientpb.GroupCreate{Uids: uids, Cmid: cmid}}}
}

func addReq(conv string, uids ...string) *pb.GroupRequest {
	return &pb.GroupRequest{Op: &pb.GroupRequest_Add{Add: &clientpb.GroupAdd{Conv: conv, Uids: uids}}}
}

func leaveReq(conv string) *pb.GroupRequest {
	return &pb.GroupRequest{Op: &pb.GroupRequest_Leave{Leave: &clientpb.GroupLeave{Conv: conv}}}
}

func removeReq(conv, uid string) *pb.GroupRequest {
	return &pb.GroupRequest{Op: &pb.GroupRequest_Remove{Remove: &clientpb.GroupRemove{Conv: conv, Uid: uid}}}
}

func TestGroupRPCMapsOpsAndCodes(t *testing.T) {
	f := &fakeMsgs{}
	r := newRig(t, DefaultConfig(), f)
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	base := msgstore.GroupReq{AppID: "app", Actor: a.Uid, ActorDev: "dev-" + a.Uid}
	for _, c := range []struct {
		req  *pb.GroupRequest
		want msgstore.GroupReq
	}{
		{createReq("k1", "b", "c"), msgstore.GroupReq{Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{"b", "c"}, Cmid: "k1"}},
		{addReq(groupConv, "d"), msgstore.GroupReq{Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: groupConv, UIDs: []string{"d"}}},
		{leaveReq(groupConv), msgstore.GroupReq{Op: clientpb.GroupOp_GROUP_OP_LEAVE, Conv: groupConv}},
		{removeReq(groupConv, "b"), msgstore.GroupReq{Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: groupConv, UIDs: []string{"b"}}},
	} {
		want := c.want
		want.AppID, want.Actor, want.ActorDev = base.AppID, base.Actor, base.ActorDev
		if resp := r.group(t, a, c.req); resp.Code != cOK {
			t.Fatalf("%v: %v", want.Op, resp)
		}
		f.mu.Lock()
		got := f.lastGroup
		f.mu.Unlock()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("store request %+v, want %+v", got, want)
		}
	}

	for _, c := range []struct {
		err  error
		want clientpb.MsgCode
	}{
		{msgstore.ErrNotGroupOwner, clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER},
		{msgstore.ErrTooLarge, clientpb.MsgCode_MSG_CODE_TOO_LARGE},
		{msgstore.ErrNotMember, clientpb.MsgCode_MSG_CODE_NOT_MEMBER},
		{msgstore.ErrBadRequest, cBad},
		{errors.New("boom"), cUnavail},
	} {
		f.mu.Lock()
		f.group = func(context.Context, msgstore.GroupReq) (msgstore.GroupResult, error) {
			return msgstore.GroupResult{}, fmt.Errorf("wrapped: %w", c.err)
		}
		f.mu.Unlock()
		if resp := r.group(t, a, removeReq(groupConv, "b")); resp.Code != c.want {
			t.Fatalf("%v: code %v, want %v", c.err, resp.Code, c.want)
		}
	}

	n := f.n()
	if resp := r.group(t, a, &pb.GroupRequest{}); resp.Code != cBad {
		t.Fatalf("no op: %v", resp)
	}
	if f.n() != n {
		t.Fatal("no op: the store was called")
	}
	if got := groupsTotal(r, "remove", clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER); got != 1 {
		t.Fatalf("groups_total{remove,NOT_GROUP_OWNER} = %v", got)
	}
	if got := groupsTotal(r, "unknown", cBad); got != 1 {
		t.Fatalf("groups_total{unknown,BAD_REQUEST} = %v", got)
	}
}

func TestGroupNeedsOwnership(t *testing.T) {
	f := &fakeMsgs{}
	r := newRig(t, DefaultConfig(), f)
	a, other := caller(testredis.UID()), caller("")
	if resp := r.group(t, a, leaveReq(groupConv)); resp.Code != cMissing {
		t.Fatalf("no field: %v", resp)
	}
	other.Uid = a.Uid
	own(t, r.rdb, other)
	if resp := r.group(t, a, leaveReq(groupConv)); resp.Code != cNotOwn {
		t.Fatalf("another connection: %v", resp)
	}
	if f.n() != 0 {
		t.Fatalf("store called %d times without ownership", f.n())
	}
	bad := caller(a.Uid)
	bad.Owner = ""
	if _, err := r.svc.Group(bg, &pb.GroupRequest{Caller: bad, Op: leaveReq(groupConv).Op}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("caller without owner: %v", err)
	}
}

func TestGroupNoChangeFansNothingOut(t *testing.T) {
	f := &fakeMsgs{group: func(context.Context, msgstore.GroupReq) (msgstore.GroupResult, error) {
		return msgstore.GroupResult{Conv: groupConv}, nil
	}}
	r := newRig(t, DefaultConfig(), f)
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	resp := r.group(t, a, addReq(groupConv, "b"))
	if !proto.Equal(resp, &clientpb.GroupResp{Code: cOK, Conv: groupConv}) {
		t.Fatalf("resp %v", resp)
	}
	r.svc.WaitFanOuts()
	if n, _, marked := f.counts(); n != 0 || len(f.changeCalls()) != 0 || len(marked) != 0 {
		t.Fatalf("FanOut %d, FanOutChange %d, marked %v; want none", n, len(f.changeCalls()), marked)
	}
}

func TestGroupFanOutUsesTheChange(t *testing.T) {
	a, b, c := caller(testredis.UID()), testredis.UID(), testredis.UID()
	ch := &clientpb.GroupChange{Op: clientpb.GroupOp_GROUP_OP_REMOVE, Actor: a.Uid, Uids: []string{b}}
	f := &fakeMsgs{group: func(context.Context, msgstore.GroupReq) (msgstore.GroupResult, error) {
		return msgstore.GroupResult{Conv: groupConv, Seq: 4, TS: 40, MVer: 3, Members: []string{a.Uid, c}, Change: ch}, nil
	}}
	f.members = func(context.Context, string, int64) ([]string, int64, error) {
		t.Error("Members called: the member list is cached")
		return nil, 0, nil
	}
	r := newNotifyRig(t, notifyCfg(nil), f)
	var mu sync.Mutex
	var read []string
	r.owners.sess = func(ctx context.Context, appid string, uids []string) ([][]string, int) {
		mu.Lock()
		read = append(read, uids...)
		mu.Unlock()
		return r.owners.Owners.SessOwners(ctx, appid, uids)
	}
	own(t, r.rdb, a)
	ownAs(t, r.rdb, a.Uid, "app", session.PC, "gw-1", 7, 900)
	ownAs(t, r.rdb, b, "app", session.Mobile, "gw-2", 3, 5)
	ownAs(t, r.rdb, c, "app", session.Mobile, "gw-2", 3, 6)

	resp := r.group(t, a, removeReq(groupConv, b))
	if !proto.Equal(resp, &clientpb.GroupResp{Code: cOK, Conv: groupConv, Seq: 4, Ts: 40}) {
		t.Fatalf("resp %v", resp)
	}
	r.svc.WaitFanOuts()
	got := f.changeCalls()
	if len(got) != 1 || got[0].seq != 4 || fmt.Sprint(got[0].uids) != fmt.Sprint([]string{a.Uid, c}) || !proto.Equal(got[0].ch, ch) {
		t.Fatalf("FanOutChange calls %+v", got)
	}
	if _, _, marked := f.counts(); fmt.Sprint(marked) != fmt.Sprint([]string{groupConv + "/4"}) {
		t.Fatalf("marked %v", marked)
	}
	if hit := testutil.ToFloat64(r.m.MemberCache.WithLabelValues("hit")); hit != 1 {
		t.Fatalf("member_cache{hit} = %v", hit)
	}
	waitFor(t, 3*time.Second, "entries on both gateways", func() bool { return r.g1.entryCount() == 1 && r.g2.entryCount() == 2 })
	time.Sleep(100 * time.Millisecond)
	if r.g1.entryCount() != 1 || r.g2.entryCount() != 2 {
		t.Fatalf("entries gw-1 %d gw-2 %d, want 1 and 2", r.g1.entryCount(), r.g2.entryCount())
	}
	mu.Lock()
	sorted := slices.Sorted(slices.Values(read))
	mu.Unlock()
	if want := slices.Sorted(slices.Values([]string{a.Uid, b, c})); fmt.Sprint(sorted) != fmt.Sprint(want) {
		t.Fatalf("sess read for %v, want %v", sorted, want)
	}
	req := r.g1.requests()[0]
	if e := req.Entries[0]; e.ConnId != 900 || e.Uid != a.Uid {
		t.Fatalf("gw-1 entry %+v, want a's second connection", e)
	}
	var conns []string
	for _, rq := range r.g2.requests() {
		for _, e := range rq.Entries {
			conns = append(conns, fmt.Sprint(e.Uid, "/", e.ConnId))
		}
	}
	slices.Sort(conns)
	if want := slices.Sorted(slices.Values([]string{b + "/5", c + "/6"})); fmt.Sprint(conns) != fmt.Sprint(want) {
		t.Fatalf("gw-2 entries %v, want %v", conns, want)
	}
	m := req.Msgs[req.Entries[0].Msg].GetMsg()
	if m.GetKind() != clientpb.MsgKind_MSG_KIND_SYSTEM || m.GetFrom() != a.Uid || m.GetSeq() != 4 || m.GetTs() != 40 {
		t.Fatalf("inline msg %v", m)
	}
	if body, err := msgstore.DecodeChange(m.GetBody()); err != nil || !proto.Equal(body, ch) {
		t.Fatalf("inline body %v %v, want %v", body, err, ch)
	}
}

func TestGroupCreateResentRedoesAnUnfinishedFanOut(t *testing.T) {
	a := caller(testredis.UID())
	ch := &clientpb.GroupChange{Op: clientpb.GroupOp_GROUP_OP_CREATE, Actor: a.Uid, Uids: []string{a.Uid, "b"}, Owner: a.Uid}
	res := msgstore.GroupResult{Conv: groupConv, Seq: 1, TS: 10, Change: ch, Dup: true}
	f := &fakeMsgs{}
	f.group = func(context.Context, msgstore.GroupReq) (msgstore.GroupResult, error) { return res, nil }
	r := newNotifyRig(t, notifyCfg(nil), f)
	own(t, r.rdb, a)
	if resp := r.group(t, a, createReq("k1", "b")); !proto.Equal(resp, &clientpb.GroupResp{Code: cOK, Conv: groupConv, Seq: 1, Ts: 10}) {
		t.Fatalf("resp %v", resp)
	}
	r.svc.WaitFanOuts()
	if got := f.changeCalls(); len(got) != 1 || got[0].seq != 1 || !proto.Equal(got[0].ch, ch) {
		t.Fatalf("FanOutChange calls %+v", got)
	}
	if _, m, _ := f.counts(); m != 1 {
		t.Fatalf("Members called %d times, want 1 (a head read)", m)
	}
	waitFor(t, 3*time.Second, "a plain notify", func() bool { return notifyMsgs(r.rig, "plain") == 1 })
	if got := notifyMsgs(r.rig, "inline"); got != 0 {
		t.Fatalf("notify_msgs{inline} = %v", got)
	}

	f.mu.Lock()
	res.Fanned = true
	f.mu.Unlock()
	r.group(t, a, createReq("k1", "b"))
	r.svc.WaitFanOuts()
	if got := f.changeCalls(); len(got) != 1 {
		t.Fatalf("a fanned resend: %d FanOutChange calls, want 1", len(got))
	}
}

// Review O8: an undecodable system body is fanned out once as a user
// message and never claimed again.
func TestRepairOfABadSystemBodyEnds(t *testing.T) {
	f := &fakeMsgs{}
	var once sync.Once
	f.claim = func() (u msgstore.Unfanned, ok bool, err error) {
		once.Do(func() {
			u, ok = msgstore.Unfanned{Conv: groupConv, Seq: 5, Kind: msgstore.KindSystem, Body: []byte{0xff}}, true
		})
		return u, ok, nil
	}
	r := newRig(t, DefaultConfig(), f)
	if n := r.svc.repairOnce(bg); n != 1 {
		t.Fatalf("repairOnce = %d, want 1", n)
	}
	if got := testutil.ToFloat64(r.m.Repaired.WithLabelValues("bad_body")); got != 1 {
		t.Fatalf("repaired{bad_body} = %v", got)
	}
	if got := testutil.ToFloat64(r.m.Repaired.WithLabelValues("ok")); got != 0 {
		t.Fatalf("repaired{ok} = %v, want 0", got)
	}
	n, _, marked := f.counts()
	if n != 1 || len(f.changeCalls()) != 0 || fmt.Sprint(marked) != fmt.Sprint([]string{groupConv + "/5"}) {
		t.Fatalf("FanOut %d, FanOutChange %d, marked %v", n, len(f.changeCalls()), marked)
	}
	if n := r.svc.repairOnce(bg); n != 0 {
		t.Fatalf("second repairOnce = %d", n)
	}
}
