package msg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestSendAddressing(t *testing.T) {
	f := &fakeMsgs{}
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	own(t, r.rdb, a)
	ack := r.send(t, a, &clientpb.SendReq{ToUid: "b", Cmid: "c1", Body: []byte("x")})
	want := msgstore.SendReq{AppID: "app", From: "a", FromDev: "dev-a", Conv: "s:app:a:b", Cmid: "c1", Body: []byte("x")}
	if ack.Code != cOK || ack.Conv != "s:app:a:b" || fmt.Sprint(f.lastSend) != fmt.Sprint(want) {
		t.Fatalf("to_uid: ack %v, store saw %+v", ack, f.lastSend)
	}
	if ack.Seq != 1 || ack.Ts != 1000 {
		t.Fatalf("ack seq/ts: %v", ack)
	}
	r.send(t, a, &clientpb.SendReq{Conv: "g:app:0123456789abcdef01234567", Cmid: "c2"})
	if f.lastSend.Conv != "g:app:0123456789abcdef01234567" {
		t.Fatalf("conv: store saw %q", f.lastSend.Conv)
	}
	calls, reads := f.n(), r.owners.n.Load()
	for name, req := range map[string]*clientpb.SendReq{
		"both":    {Conv: "s:app:a:b", ToUid: "b", Cmid: "c"},
		"neither": {Cmid: "c"},
		"self":    {ToUid: "a", Cmid: "c"},
		"bad uid": {ToUid: "b:c", Cmid: "c"},
	} {
		if got := r.send(t, a, req).Code; got != cBad {
			t.Errorf("%s: %v, want BAD_REQUEST", name, got)
		}
	}
	if f.n() != calls || r.owners.n.Load() != reads {
		t.Fatalf("a bad address reached the store (%d→%d) or Redis (%d→%d)", calls, f.n(), reads, r.owners.n.Load())
	}
}

func TestSendMapsStoreErrors(t *testing.T) {
	f := &fakeMsgs{}
	r := newRig(t, DefaultConfig(), f)
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	for _, tc := range []struct {
		err  error
		want clientpb.MsgCode
	}{
		{msgstore.ErrBadRequest, cBad},
		{fmt.Errorf("x: %w", msgstore.ErrTooLarge), clientpb.MsgCode_MSG_CODE_TOO_LARGE},
		{msgstore.ErrNotMember, clientpb.MsgCode_MSG_CODE_NOT_MEMBER},
		{fmt.Errorf("driver: %w", errors.New("connection reset")), cUnavail},
		{context.DeadlineExceeded, cUnavail},
	} {
		f.send = func(context.Context, msgstore.SendReq) (msgstore.SendResult, error) {
			return msgstore.SendResult{}, tc.err
		}
		if got := r.send(t, a, toUID("zz")).Code; got != tc.want {
			t.Errorf("%v → %v, want %v", tc.err, got, tc.want)
		}
	}
	if n := testutil.ToFloat64(r.m.Sends.WithLabelValues("UNAVAILABLE")); n != 2 {
		t.Fatalf("sends_total{UNAVAILABLE} = %v", n)
	}
	if n := testutil.ToFloat64(r.m.Sends.WithLabelValues("NOT_MEMBER")); n != 1 {
		t.Fatalf("sends_total{NOT_MEMBER} = %v", n)
	}
}

// Plan 1 minor 1: a Send has a deadline of its own.
func TestSendHasItsOwnDeadline(t *testing.T) {
	f := &fakeMsgs{send: func(ctx context.Context, _ msgstore.SendReq) (msgstore.SendResult, error) {
		<-ctx.Done()
		return msgstore.SendResult{}, ctx.Err()
	}}
	cfg := DefaultConfig()
	cfg.SendTimeout = 100 * time.Millisecond
	r := newRig(t, cfg, f)
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	start := time.Now()
	got := r.send(t, a, toUID("zz")).Code
	if d := time.Since(start); got != cUnavail || d < 100*time.Millisecond || d > 500*time.Millisecond {
		t.Fatalf("%v after %v, want UNAVAILABLE after 100-500ms", got, d)
	}
}

func TestDedupHitIsOK(t *testing.T) {
	f := &fakeMsgs{send: func(context.Context, msgstore.SendReq) (msgstore.SendResult, error) {
		return msgstore.SendResult{Seq: 4, TS: 77, Dup: true, Fanned: true}, nil
	}}
	r := newRig(t, DefaultConfig(), f)
	a := caller("a")
	own(t, r.rdb, a)
	ack := r.send(t, a, &clientpb.SendReq{ToUid: "b", Cmid: "c"})
	if !proto.Equal(ack, &clientpb.SendAck{Code: cOK, Conv: "s:app:a:b", Seq: 4, Ts: 77}) {
		t.Fatalf("ack %v", ack)
	}
	if n := testutil.ToFloat64(r.m.Dedup); n != 1 {
		t.Fatalf("dedup_total = %v", n)
	}
}

func TestBadCallerIsInvalidArgument(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	noOwner := caller("a")
	noOwner.Owner = ""
	badUID := caller("a:b")
	noPlat := caller("a")
	noPlat.Platform = pb.Platform_PLATFORM_UNSPECIFIED
	noDev := caller("a")
	noDev.DeviceId = ""
	for name, c := range map[string]*pb.Caller{"no owner": noOwner, "bad uid": badUID, "no platform": noPlat, "no device": noDev, "nil": nil} {
		if _, err := r.svc.Send(bg, sendReq(c, toUID("b"))); status.Code(err) != codes.InvalidArgument {
			t.Errorf("Send %s: %v", name, err)
		}
	}
	if _, err := r.svc.Pull(bg, &pb.PullRequest{Caller: badUID, Req: &clientpb.PullReq{Conv: "s:app:a:b"}}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("Pull bad uid: %v", err)
	}
}

func TestPullConvertsAndMaps(t *testing.T) {
	msgs := []msgstore.Message{
		{Conv: "s:app:a:b", Seq: 3, From: "a", FromDev: "d1", Cmid: "c3", Kind: msgstore.KindUser, Body: []byte("x"), TS: 30},
		{Conv: "s:app:a:b", Seq: 4, From: "b", FromDev: "d2", Kind: msgstore.KindSystem, Body: []byte("y"), TS: 40},
	}
	f := &fakeMsgs{pull: func(context.Context, msgstore.PullReq) (msgstore.PullResult, error) {
		return msgstore.PullResult{Msgs: msgs, More: true}, nil
	}}
	r := newRig(t, DefaultConfig(), f)
	b := caller("b")
	b.Owner = "" // Pull checks no ownership; no sess field either
	resp := r.pull(t, b, &clientpb.PullReq{Conv: "s:app:a:b", AfterSeq: 2, Limit: 5})
	want := &clientpb.PullResp{Code: cOK, More: true, Msgs: []*clientpb.Message{
		{Seq: 3, From: "a", FromDev: "d1", Cmid: "c3", Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: 30, Body: []byte("x")},
		{Seq: 4, From: "b", FromDev: "d2", Kind: clientpb.MsgKind_MSG_KIND_SYSTEM, Ts: 40, Body: []byte("y")},
	}}
	if !proto.Equal(resp, want) {
		t.Fatalf("resp %v", resp)
	}
	if fmt.Sprint(f.lastPull) != fmt.Sprint(msgstore.PullReq{AppID: "app", UID: "b", Conv: "s:app:a:b", AfterSeq: 2, Limit: 5}) {
		t.Fatalf("store saw %+v", f.lastPull)
	}
	if r.owners.n.Load() != 0 {
		t.Fatal("Pull read the slot owner")
	}
	for err, want := range map[error]clientpb.MsgCode{msgstore.ErrNotMember: clientpb.MsgCode_MSG_CODE_NOT_MEMBER,
		msgstore.ErrBadRequest: cBad, errors.New("down"): cUnavail} {
		f.pull = func(context.Context, msgstore.PullReq) (msgstore.PullResult, error) {
			return msgstore.PullResult{}, err
		}
		if got := r.pull(t, b, &clientpb.PullReq{Conv: "s:app:a:b"}); got.Code != want || len(got.Msgs) != 0 {
			t.Errorf("%v → %v", err, got)
		}
	}
}

func TestValidateNotifyRules(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Fatalf("defaults: %v", err)
	}
	for _, c := range []struct {
		name string
		mut  func(*Config)
		want string // "" means valid
	}{
		{"InlineMax", func(c *Config) { c.InlineMax = 0 }, "InlineMax 0 must be positive"},
		{"NotifyReadTimeout", func(c *Config) { c.NotifyReadTimeout = 0 }, "NotifyReadTimeout 0s must be positive"},
		{"NotifyQueue", func(c *Config) { c.NotifyQueue = 0 }, "NotifyQueue 0 must be positive"},
		{"NotifyLinger", func(c *Config) { c.NotifyLinger = 0 }, "NotifyLinger 0s must be positive"},
		{"NotifyBatch", func(c *Config) { c.NotifyBatch = -1 }, "NotifyBatch -1 must be positive"},
		{"NotifyBatchBytes", func(c *Config) { c.NotifyBatchBytes = 0 }, "NotifyBatchBytes 0 must be positive"},
		{"NotifyTimeout", func(c *Config) { c.NotifyTimeout = 0 }, "NotifyTimeout 0s must be positive"},
		{"NotifyIdle", func(c *Config) { c.NotifyIdle = 0 }, "NotifyIdle 0s must be positive"},
		{"NotifyInflight", func(c *Config) { c.NotifyInflight = 0 }, "NotifyInflight 0 must be positive"},
		{"inline over batch", func(c *Config) { c.InlineMax = c.NotifyBatchBytes - 255 },
			"InlineMax 65281 + 256 must not exceed NotifyBatchBytes 65536"},
		{"inline at batch", func(c *Config) { c.InlineMax = c.NotifyBatchBytes - 256 }, ""},
	} {
		cfg := DefaultConfig()
		c.mut(&cfg)
		err := cfg.Validate()
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: %v, want valid", c.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.name, err, c.want)
		}
	}
}
