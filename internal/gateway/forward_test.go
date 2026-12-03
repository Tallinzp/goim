package gateway

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/session"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeMsg is the Msg client: it records requests and answers from send and
// pull, after block is closed (or at once when block is nil) or its ctx ends.
type fakeMsg struct {
	mu     sync.Mutex
	sends  []*pb.SendRequest
	pulls  []*pb.PullRequest
	block  chan struct{}
	send   func(*pb.SendRequest) (*clientpb.SendAck, error)
	pull   func(*pb.PullRequest) (*clientpb.PullResp, error)
	syncs  []*pb.SyncRequest
	reads  []*pb.ReadRequest
	groups []*pb.GroupRequest
	group  func(*pb.GroupRequest) (*clientpb.GroupResp, error)
}

func (f *fakeMsg) wait(ctx context.Context) error {
	f.mu.Lock()
	b := f.block
	f.mu.Unlock()
	if b == nil {
		return nil
	}
	select {
	case <-b:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (f *fakeMsg) Send(ctx context.Context, in *pb.SendRequest, _ ...grpc.CallOption) (*clientpb.SendAck, error) {
	f.mu.Lock()
	f.sends = append(f.sends, in)
	fn := f.send
	f.mu.Unlock()
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	if fn == nil {
		return &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: "s:app:a:b", Seq: 7, Ts: 70}, nil
	}
	return fn(in)
}

func (f *fakeMsg) Pull(ctx context.Context, in *pb.PullRequest, _ ...grpc.CallOption) (*clientpb.PullResp, error) {
	f.mu.Lock()
	f.pulls = append(f.pulls, in)
	fn := f.pull
	f.mu.Unlock()
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	if fn == nil {
		return &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_OK, More: true,
			Msgs: []*clientpb.Message{{Seq: 3, From: "a", Body: []byte("x")}}}, nil
	}
	return fn(in)
}

func (f *fakeMsg) Sync(ctx context.Context, in *pb.SyncRequest, _ ...grpc.CallOption) (*clientpb.SyncResp, error) {
	f.mu.Lock()
	f.syncs = append(f.syncs, in)
	f.mu.Unlock()
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	return &clientpb.SyncResp{Code: clientpb.MsgCode_MSG_CODE_OK, Ver: 9,
		Entries: []*clientpb.ConvEntry{{Conv: "s:app:a:b", Last: 3, V: 9}}}, nil
}

func (f *fakeMsg) Read(ctx context.Context, in *pb.ReadRequest, _ ...grpc.CallOption) (*clientpb.ReadAck, error) {
	f.mu.Lock()
	f.reads = append(f.reads, in)
	f.mu.Unlock()
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	return &clientpb.ReadAck{Code: clientpb.MsgCode_MSG_CODE_OK}, nil
}

func (f *fakeMsg) Group(ctx context.Context, in *pb.GroupRequest, _ ...grpc.CallOption) (*clientpb.GroupResp, error) {
	f.mu.Lock()
	f.groups = append(f.groups, in)
	fn := f.group
	f.mu.Unlock()
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	if fn == nil {
		return &clientpb.GroupResp{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: testGroupConv, Seq: 5, Ts: 50}, nil
	}
	return fn(in)
}

const testGroupConv = "g:app:aaaaaaaaaaaaaaaaaaaaaaaa"

func (f *fakeMsg) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sends) + len(f.pulls) + len(f.syncs) + len(f.reads) + len(f.groups)
}

// withMsg gives h's gateway a fake Msg client and a run context.
func withMsg(h *core, f *fakeMsg) {
	h.g.msgC, h.g.runCtx = f, context.Background()
}

// frames waits until k has sent n frames with cmd and returns them.
func frames(t *testing.T, k *fakeLink, cmd clientpb.Cmd, n int) []frame {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var fs []frame
		for _, f := range k.sent() {
			if f.cmd == cmd {
				fs = append(fs, f)
			}
		}
		if len(fs) >= n || time.Now().After(deadline) {
			if len(fs) != n {
				t.Fatalf("%d %v frames, want %d", len(fs), cmd, n)
			}
			return fs
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func decode[T proto.Message](t *testing.T, f frame, m T) T {
	t.Helper()
	if err := proto.Unmarshal(f.body, m); err != nil {
		t.Fatal(err)
	}
	return m
}

var sendBody = &clientpb.SendReq{ToUid: "b", Cmid: "c1", Body: []byte("hi")}

func TestSendIsForwardedWithTheCaller(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_SEND, 9, sendBody)
	fs := frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)
	if fs[0].reqID != 9 {
		t.Fatalf("req_id %d", fs[0].reqID)
	}
	ack := decode(t, fs[0], &clientpb.SendAck{})
	if !proto.Equal(ack, &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: "s:app:a:b", Seq: 7, Ts: 70}) {
		t.Fatalf("ack %v", ack)
	}
	want := &pb.SendRequest{Caller: &pb.Caller{Uid: "u1", Appid: "app", Platform: pb.Platform_PLATFORM_MOBILE,
		DeviceId: "dev-u1", Owner: session.Owner("gw-1", 0xE1, k.c.id)}, Req: sendBody}
	if !proto.Equal(f.sends[0], want) {
		t.Fatalf("msg saw %v, want %v", f.sends[0], want)
	}
}

func TestPullIsForwarded(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	req := &clientpb.PullReq{Conv: "s:app:a:b", AfterSeq: 2, Limit: 10}
	h.frame(k, clientpb.Cmd_CMD_PULL, 4, req)
	fs := frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 1)
	resp := decode(t, fs[0], &clientpb.PullResp{})
	if fs[0].reqID != 4 || resp.Code != clientpb.MsgCode_MSG_CODE_OK || !resp.More || len(resp.Msgs) != 1 {
		t.Fatalf("req_id %d, resp %v", fs[0].reqID, resp)
	}
	if !proto.Equal(f.pulls[0].Req, req) || f.pulls[0].Caller.GetUid() != "u1" {
		t.Fatalf("msg saw %v", f.pulls[0])
	}
}

// Review Focus 2: the in-flight Busy answers one request and keeps the connection.
func TestInflightLimitAnswersBusyAndStaysOpen(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{block: make(chan struct{})}
	withMsg(h, f)
	k := h.online(0, "u1")
	for i := range 16 {
		h.frame(k, clientpb.Cmd_CMD_SEND, uint32(i+1), sendBody)
	}
	h.frame(k, clientpb.Cmd_CMD_SEND, 17, sendBody)
	busy := frames(t, k, clientpb.Cmd_CMD_BUSY, 1)
	b := decode(t, busy[0], &clientpb.Busy{})
	if busy[0].reqID != 17 || b.RetryAfterMs < 1000 || b.RetryAfterMs > 3000 {
		t.Fatalf("busy req_id %d retry %d", busy[0].reqID, b.RetryAfterMs)
	}
	if k.isClosed() {
		t.Fatal("the connection was closed")
	}
	if n := testutil.ToFloat64(h.g.m.MsgBusy.WithLabelValues("inflight")); n != 1 {
		t.Fatalf("msg_busy_total{inflight} = %v", n)
	}
	close(f.block)
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 16)
	h.frame(k, clientpb.Cmd_CMD_SEND, 18, sendBody)
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 17)
	if f.calls() != 17 {
		t.Fatalf("msg calls %d, want 17", f.calls())
	}
}

func TestPullLimitIsTwo(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{block: make(chan struct{})}
	withMsg(h, f)
	k := h.online(0, "u1")
	pull := &clientpb.PullReq{Conv: "s:app:a:b"}
	h.frame(k, clientpb.Cmd_CMD_PULL, 1, pull)
	h.frame(k, clientpb.Cmd_CMD_PULL, 2, pull)
	h.frame(k, clientpb.Cmd_CMD_PULL, 3, pull)
	h.frame(k, clientpb.Cmd_CMD_SEND, 4, sendBody)
	if fs := frames(t, k, clientpb.Cmd_CMD_BUSY, 1); fs[0].reqID != 3 {
		t.Fatalf("busy req_id %d", fs[0].reqID)
	}
	if n := testutil.ToFloat64(h.g.m.MsgBusy.WithLabelValues("pull")); n != 1 {
		t.Fatalf("msg_busy_total{pull} = %v", n)
	}
	close(f.block)
	frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 2)
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)
}

func TestMsgFailureAnswersUnavailable(t *testing.T) {
	h := newCore(t, func(c *Config) { c.MsgTimeout = 50 * time.Millisecond })
	f := &fakeMsg{
		send: func(*pb.SendRequest) (*clientpb.SendAck, error) { return nil, status.Error(codes.Unavailable, "down") },
		pull: func(*pb.PullRequest) (*clientpb.PullResp, error) { return nil, status.Error(codes.Unavailable, "down") },
	}
	withMsg(h, f)
	k := h.online(0, "u1")
	unavailable := clientpb.MsgCode_MSG_CODE_UNAVAILABLE
	h.frame(k, clientpb.Cmd_CMD_SEND, 1, sendBody)
	h.frame(k, clientpb.Cmd_CMD_PULL, 2, &clientpb.PullReq{Conv: "s:app:a:b"})
	if ack := decode(t, frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)[0], &clientpb.SendAck{}); ack.Code != unavailable {
		t.Fatalf("send: %v", ack)
	}
	if resp := decode(t, frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 1)[0], &clientpb.PullResp{}); resp.Code != unavailable {
		t.Fatalf("pull: %v", resp)
	}
	f.mu.Lock()
	f.send, f.block = nil, make(chan struct{}) // never closed: the 50ms deadline ends the call
	f.mu.Unlock()
	h.frame(k, clientpb.Cmd_CMD_SEND, 3, sendBody)
	if fs := frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 2); decode(t, fs[1], &clientpb.SendAck{}).Code != unavailable {
		t.Fatalf("timeout: %v", fs[1])
	}
	f.mu.Lock()
	f.block = nil
	f.mu.Unlock()
	for i := range 16 {
		h.frame(k, clientpb.Cmd_CMD_SEND, uint32(10+i), sendBody)
	}
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 18)
	if k.last(t, clientpb.Cmd_CMD_BUSY, nil) {
		t.Fatal("the failed calls leaked in-flight slots")
	}
}

func TestBadBodyAnswersBadRequest(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	k.loop.do(func() { h.g.Frame(k.c, clientpb.Cmd_CMD_SEND, 5, []byte{0xff, 0xff}) })
	k.loop.do(func() { h.g.Frame(k.c, clientpb.Cmd_CMD_PULL, 6, []byte{0xff, 0xff}) })
	if ack := decode(t, frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)[0], &clientpb.SendAck{}); ack.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
		t.Fatalf("send: %v", ack)
	}
	if resp := decode(t, frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 1)[0], &clientpb.PullResp{}); resp.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
		t.Fatalf("pull: %v", resp)
	}
	if f.calls() != 0 || k.isClosed() {
		t.Fatalf("calls %d, closed %v", f.calls(), k.isClosed())
	}
}

// Review Focus 1: a reply after the close is dropped and leaks nothing.
func TestReplyAfterCloseIsDropped(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{block: make(chan struct{})}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_SEND, 1, sendBody)
	k.clientClose()
	h.sync()
	before := len(k.sent())
	close(f.block)
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(h.g.m.MsgRequests.WithLabelValues("send", "dropped")) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("msg_requests_total{send,dropped} never reached 1")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(k.sent()) != before {
		t.Fatal("a frame was sent after the close")
	}
	f.mu.Lock()
	f.block = nil
	f.mu.Unlock()
	k2 := h.online(0, "u2")
	for i := range 16 {
		h.frame(k2, clientpb.Cmd_CMD_SEND, uint32(i+1), sendBody)
	}
	frames(t, k2, clientpb.Cmd_CMD_SEND_ACK, 16)
	if k2.last(t, clientpb.Cmd_CMD_BUSY, nil) {
		t.Fatal("Busy on a new connection")
	}
}

func TestSendBeforeLoginClosesTheConnection(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.authed(0)
	h.frame(k, clientpb.Cmd_CMD_SEND, 1, sendBody)
	if !k.isClosed() || testutil.ToFloat64(h.g.m.Closes.WithLabelValues("protocol")) != 1 || f.calls() != 0 {
		t.Fatalf("closed %v, protocol closes %v, calls %d", k.isClosed(),
			testutil.ToFloat64(h.g.m.Closes.WithLabelValues("protocol")), f.calls())
	}
}

func TestForwardSyncAndRead(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_SYNC, 21, &clientpb.SyncReq{Ver: 4})
	h.frame(k, clientpb.Cmd_CMD_READ, 22, &clientpb.ReadReq{Conv: "s:app:a:b", Seq: 3})
	sf := frames(t, k, clientpb.Cmd_CMD_SYNC_RESP, 1)[0]
	sr := decode(t, sf, &clientpb.SyncResp{})
	if sf.reqID != 21 || sr.Code != clientpb.MsgCode_MSG_CODE_OK || sr.Ver != 9 || len(sr.Entries) != 1 {
		t.Fatalf("sync: req_id %d, %v", sf.reqID, sr)
	}
	rf := frames(t, k, clientpb.Cmd_CMD_READ_ACK, 1)[0]
	if ra := decode(t, rf, &clientpb.ReadAck{}); rf.reqID != 22 || ra.Code != clientpb.MsgCode_MSG_CODE_OK {
		t.Fatalf("read: req_id %d, %v", rf.reqID, ra)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.syncs[0].Req.GetVer() != 4 || f.syncs[0].Caller.GetUid() != "u1" || f.syncs[0].Caller.GetOwner() == "" {
		t.Fatalf("msg saw sync %v", f.syncs[0])
	}
	if f.reads[0].Req.GetSeq() != 3 || f.reads[0].Req.GetConv() != "s:app:a:b" || f.reads[0].Caller.GetUid() != "u1" {
		t.Fatalf("msg saw read %v", f.reads[0])
	}
	if n := testutil.ToFloat64(h.g.m.MsgRequests.WithLabelValues("sync", "ok")); n != 1 {
		t.Fatalf("msg_requests{sync,ok} = %v", n)
	}
}

func TestSyncSharesThePullLimit(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{block: make(chan struct{})}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_PULL, 1, &clientpb.PullReq{Conv: "s:app:a:b"})
	h.frame(k, clientpb.Cmd_CMD_SYNC, 2, &clientpb.SyncReq{})
	h.frame(k, clientpb.Cmd_CMD_SYNC, 3, &clientpb.SyncReq{})
	h.frame(k, clientpb.Cmd_CMD_READ, 4, &clientpb.ReadReq{Conv: "s:app:a:b", Seq: 1})
	if fs := frames(t, k, clientpb.Cmd_CMD_BUSY, 1); fs[0].reqID != 3 {
		t.Fatalf("busy req_id %d", fs[0].reqID)
	}
	if n := testutil.ToFloat64(h.g.m.MsgBusy.WithLabelValues("pull")); n != 1 {
		t.Fatalf("msg_busy_total{pull} = %v", n)
	}
	close(f.block)
	frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 1)
	frames(t, k, clientpb.Cmd_CMD_SYNC_RESP, 1)
	frames(t, k, clientpb.Cmd_CMD_READ_ACK, 1)
	h.frame(k, clientpb.Cmd_CMD_SYNC, 5, &clientpb.SyncReq{})
	frames(t, k, clientpb.Cmd_CMD_SYNC_RESP, 2)
}

func TestForwardBadSyncBody(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	k.loop.do(func() { h.g.Frame(k.c, clientpb.Cmd_CMD_SYNC, 5, []byte{0xff, 0xff}) })
	k.loop.do(func() { h.g.Frame(k.c, clientpb.Cmd_CMD_READ, 6, []byte{0xff, 0xff}) })
	if r := decode(t, frames(t, k, clientpb.Cmd_CMD_SYNC_RESP, 1)[0], &clientpb.SyncResp{}); r.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
		t.Fatalf("sync: %v", r)
	}
	if r := decode(t, frames(t, k, clientpb.Cmd_CMD_READ_ACK, 1)[0], &clientpb.ReadAck{}); r.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
		t.Fatalf("read: %v", r)
	}
	if f.calls() != 0 || k.isClosed() {
		t.Fatalf("calls %d, closed %v", f.calls(), k.isClosed())
	}
}

func TestGroupCommandsAreForwarded(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_GROUP_CREATE, 31, &clientpb.GroupCreate{Uids: []string{"u2", "u3"}, Cmid: "c1"})
	frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 1)
	h.frame(k, clientpb.Cmd_CMD_GROUP_ADD, 32, &clientpb.GroupAdd{Conv: testGroupConv, Uids: []string{"u4"}})
	frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 2)
	h.frame(k, clientpb.Cmd_CMD_GROUP_LEAVE, 33, &clientpb.GroupLeave{Conv: testGroupConv})
	frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 3)
	h.frame(k, clientpb.Cmd_CMD_GROUP_REMOVE, 34, &clientpb.GroupRemove{Conv: testGroupConv, Uid: "u2"})
	fs := frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 4)
	for i, fr := range fs {
		resp := decode(t, fr, &clientpb.GroupResp{})
		if fr.reqID != uint32(31+i) || resp.Code != clientpb.MsgCode_MSG_CODE_OK || resp.Conv != testGroupConv || resp.Seq != 5 {
			t.Fatalf("frame %d: req_id %d, %v", i, fr.reqID, resp)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.groups) != 4 {
		t.Fatalf("%d group calls", len(f.groups))
	}
	g := f.groups
	if c := g[0].GetCreate(); len(c.GetUids()) != 2 || c.Uids[0] != "u2" || c.Uids[1] != "u3" || c.GetCmid() != "c1" {
		t.Fatalf("create: %v", g[0])
	}
	if a := g[1].GetAdd(); a.GetConv() != testGroupConv || len(a.GetUids()) != 1 || a.Uids[0] != "u4" {
		t.Fatalf("add: %v", g[1])
	}
	if l := g[2].GetLeave(); l.GetConv() != testGroupConv {
		t.Fatalf("leave: %v", g[2])
	}
	if r := g[3].GetRemove(); r.GetConv() != testGroupConv || r.GetUid() != "u2" {
		t.Fatalf("remove: %v", g[3])
	}
	for i, r := range g {
		if r.Caller.GetUid() != "u1" || r.Caller.GetOwner() == "" {
			t.Fatalf("caller %d: %v", i, r.Caller)
		}
	}
	if n := testutil.ToFloat64(h.g.m.MsgRequests.WithLabelValues("group", "ok")); n != 4 {
		t.Fatalf("msg_requests{group,ok} = %v", n)
	}
}

func TestGroupFailureAnswersUnavailable(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{group: func(*pb.GroupRequest) (*clientpb.GroupResp, error) {
		return nil, status.Error(codes.Unavailable, "down")
	}}
	withMsg(h, f)
	k := h.online(0, "u1")
	h.frame(k, clientpb.Cmd_CMD_GROUP_LEAVE, 8, &clientpb.GroupLeave{Conv: testGroupConv})
	fr := frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 1)[0]
	if resp := decode(t, fr, &clientpb.GroupResp{}); fr.reqID != 8 || resp.Code != clientpb.MsgCode_MSG_CODE_UNAVAILABLE {
		t.Fatalf("req_id %d, %v", fr.reqID, resp)
	}
	if n := testutil.ToFloat64(h.g.m.MsgRequests.WithLabelValues("group", "unavailable")); n != 1 {
		t.Fatalf("msg_requests{group,unavailable} = %v", n)
	}
}

func TestGroupBadBodyAnswersBadRequest(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{}
	withMsg(h, f)
	k := h.online(0, "u1")
	k.loop.do(func() { h.g.Frame(k.c, clientpb.Cmd_CMD_GROUP_ADD, 5, []byte{0xff}) })
	if r := decode(t, frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 1)[0], &clientpb.GroupResp{}); r.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
		t.Fatalf("group: %v", r)
	}
	if f.calls() != 0 || k.isClosed() {
		t.Fatalf("calls %d, closed %v", f.calls(), k.isClosed())
	}
}

func TestGroupIsNotHeavy(t *testing.T) {
	h := newCore(t, nil)
	f := &fakeMsg{block: make(chan struct{})}
	withMsg(h, f)
	k := h.online(0, "u1")
	pull := &clientpb.PullReq{Conv: "s:app:a:b"}
	h.frame(k, clientpb.Cmd_CMD_PULL, 1, pull)
	h.frame(k, clientpb.Cmd_CMD_PULL, 2, pull)
	h.frame(k, clientpb.Cmd_CMD_GROUP_LEAVE, 3, &clientpb.GroupLeave{Conv: testGroupConv})
	close(f.block)
	frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 2)
	frames(t, k, clientpb.Cmd_CMD_GROUP_RESP, 1)
	f.mu.Lock()
	n := len(f.groups)
	f.mu.Unlock()
	if n != 1 || k.last(t, clientpb.Cmd_CMD_BUSY, nil) {
		t.Fatalf("group calls %d, busy seen", n)
	}
}
