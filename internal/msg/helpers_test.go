package msg

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"github.com/Tallinzp/goim/internal/store"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

var bg = context.Background()

var connSeq atomic.Uint64

// caller returns an identity on gateway gw-1, epoch 7, with a new conn_id.
func caller(uid string) *pb.Caller {
	return &pb.Caller{Uid: uid, Appid: "app", Platform: pb.Platform_PLATFORM_MOBILE, DeviceId: "dev-" + uid,
		Owner: session.Owner("gw-1", 7, connSeq.Add(1))}
}

// own writes c's connection into its slot field of sess:{uid}.
func own(t testing.TB, rdb redis.UniversalClient, c *pb.Caller) {
	t.Helper()
	f, _ := session.SlotField(c.Appid, session.Mobile)
	if err := rdb.HSet(bg, "sess:{"+c.Uid+"}", f, c.Owner+"|"+c.DeviceId+"|1|1|1").Err(); err != nil {
		t.Fatal(err)
	}
}

// countingOwners counts SlotOwner and SessOwners calls. A non-nil sess
// replaces the SessOwners read (set it before the first send).
type countingOwners struct {
	Owners
	n     atomic.Int64
	sessN atomic.Int64
	sess  func(ctx context.Context, appid string, uids []string) ([][]string, int)
}

func (c *countingOwners) SessOwners(ctx context.Context, appid string, uids []string) ([][]string, int) {
	c.sessN.Add(1)
	if c.sess != nil {
		return c.sess(ctx, appid, uids)
	}
	return c.Owners.SessOwners(ctx, appid, uids)
}

func (c *countingOwners) SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (string, bool, error) {
	c.n.Add(1)
	return c.Owners.SlotOwner(ctx, uid, appid, p)
}

// errOwners fails every read.
type errOwners struct{}

func (errOwners) SlotOwner(context.Context, string, string, session.Platform) (string, bool, error) {
	return "", false, redis.ErrClosed
}

func (errOwners) SessOwners(_ context.Context, _ string, uids []string) ([][]string, int) {
	return make([][]string, len(uids)), len(uids)
}

// fakeMsgs answers from send and pull, and records the last requests.
type fakeMsgs struct {
	mu       sync.Mutex
	send     func(ctx context.Context, r msgstore.SendReq) (msgstore.SendResult, error)
	pull     func(ctx context.Context, r msgstore.PullReq) (msgstore.PullResult, error)
	lastSend msgstore.SendReq
	lastPull msgstore.PullReq
	calls    int

	fanOut   func(ctx context.Context, appid, conv string, seq int64, uids []string) error
	members  func(ctx context.Context, conv string, seq int64) ([]string, int64, error)
	markRead func(ctx context.Context, r msgstore.ReadReq) error
	claim    func() (msgstore.Unfanned, bool, error) // nil: nothing to claim
	fanOuts  int                                     // FanOut calls
	memberN  int                                     // Members calls
	marked   []string                                // MarkFanned calls, "conv/seq"

	group        func(ctx context.Context, r msgstore.GroupReq) (msgstore.GroupResult, error)
	lastGroup    msgstore.GroupReq
	fanOutChange func(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error
	changes      []change // FanOutChange calls
}

// change is one FanOutChange call.
type change struct {
	seq  int64
	uids []string
	ch   *clientpb.GroupChange
}

func (f *fakeMsgs) Group(ctx context.Context, r msgstore.GroupReq) (msgstore.GroupResult, error) {
	f.mu.Lock()
	f.lastGroup, f.calls = r, f.calls+1
	fn := f.group
	f.mu.Unlock()
	if fn == nil {
		return msgstore.GroupResult{Conv: r.Conv}, nil
	}
	return fn(ctx, r)
}

func (f *fakeMsgs) FanOutChange(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error {
	f.mu.Lock()
	f.changes = append(f.changes, change{seq, append([]string(nil), uids...), ch})
	fn := f.fanOutChange
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, appid, conv, seq, uids, ch)
}

// changeCalls returns the FanOutChange calls.
func (f *fakeMsgs) changeCalls() []change {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]change(nil), f.changes...)
}

func (f *fakeMsgs) FanOut(ctx context.Context, appid, conv string, seq int64, uids []string) error {
	f.mu.Lock()
	f.fanOuts++
	fn := f.fanOut
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, appid, conv, seq, uids)
}

func (f *fakeMsgs) MarkFanned(_ context.Context, conv string, seq int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, conv+"/"+strconv.FormatInt(seq, 10))
	return nil
}

func (f *fakeMsgs) Members(ctx context.Context, conv string, seq int64) ([]string, int64, error) {
	f.mu.Lock()
	f.memberN++
	fn := f.members
	f.mu.Unlock()
	if fn == nil {
		return []string{"a", "b"}, 0, nil
	}
	return fn(ctx, conv, seq)
}

func (f *fakeMsgs) ClaimUnfanned(context.Context, time.Duration, time.Duration) (msgstore.Unfanned, bool, error) {
	f.mu.Lock()
	fn := f.claim
	f.mu.Unlock()
	if fn == nil {
		return msgstore.Unfanned{}, false, nil
	}
	return fn()
}

func (f *fakeMsgs) MarkRead(ctx context.Context, r msgstore.ReadReq) error {
	f.mu.Lock()
	fn := f.markRead
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, r)
}

func (f *fakeMsgs) Sync(context.Context, msgstore.SyncReq) (msgstore.SyncResult, error) {
	return msgstore.SyncResult{}, nil
}

func (f *fakeMsgs) Backlog(context.Context) (int64, int64, error) { return 0, 0, nil }

// counts returns the FanOut and Members calls and the MarkFanned calls.
func (f *fakeMsgs) counts() (fanOuts, members int, marked []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fanOuts, f.memberN, append([]string(nil), f.marked...)
}

// waitFor fails t when cond is not true within d.
func waitFor(t testing.TB, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("timeout: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *fakeMsgs) Send(ctx context.Context, r msgstore.SendReq) (msgstore.SendResult, error) {
	f.mu.Lock()
	f.lastSend, f.calls = r, f.calls+1
	fn := f.send
	f.mu.Unlock()
	if fn == nil {
		return msgstore.SendResult{Seq: 1, TS: 1000, Type: msgstore.TypeSingle}, nil
	}
	return fn(ctx, r)
}

func (f *fakeMsgs) Pull(ctx context.Context, r msgstore.PullReq) (msgstore.PullResult, error) {
	f.mu.Lock()
	f.lastPull, f.calls = r, f.calls+1
	fn := f.pull
	f.mu.Unlock()
	if fn == nil {
		return msgstore.PullResult{}, nil
	}
	return fn(ctx, r)
}

func (f *fakeMsgs) n() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// clock is a movable clock for the ownership cache.
type clock struct{ t atomic.Int64 }

func (c *clock) now() time.Time       { return time.Unix(0, c.t.Load()) }
func (c *clock) move(d time.Duration) { c.t.Add(int64(d)) }
func newClock() *clock                { c := &clock{}; c.t.Store(time.Unix(1_000_000, 0).UnixNano()); return c }

type rig struct {
	svc    *Service
	rdb    redis.UniversalClient
	owners *countingOwners
	msgs   Messages
	clk    *clock
	m      *Metrics
}

// newRig builds a Service on testredis (miniredis by default) and msgs, with
// the notify step off.
func newRig(t testing.TB, cfg Config, msgs Messages) *rig {
	t.Helper()
	return newRigWith(t, cfg, msgs, nil)
}

// newRigWith is newRig with a dial for the notify step (nil: off).
func newRigWith(t testing.TB, cfg Config, msgs Messages, dial DialFunc) *rig {
	t.Helper()
	rdb := testredis.New(t)
	r := &rig{rdb: rdb, owners: &countingOwners{Owners: store.New(rdb, store.DefaultConfig())}, msgs: msgs,
		clk: newClock(), m: NewMetrics(prometheus.NewRegistry())}
	r.svc = New(cfg, r.owners, msgs, r.m, dial)
	r.svc.now = r.clk.now
	t.Cleanup(func() { r.svc.stopFanOuts(); r.svc.stopNotifies() })
	return r
}

func (r *rig) send(t testing.TB, c *pb.Caller, req *clientpb.SendReq) *clientpb.SendAck {
	t.Helper()
	ack, err := r.svc.Send(bg, &pb.SendRequest{Caller: c, Req: req})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	return ack
}

func (r *rig) pull(t testing.TB, c *pb.Caller, req *clientpb.PullReq) *clientpb.PullResp {
	t.Helper()
	resp, err := r.svc.Pull(bg, &pb.PullRequest{Caller: c, Req: req})
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	return resp
}

// group sends req as c's Msg.Group.
func (r *rig) group(t testing.TB, c *pb.Caller, req *pb.GroupRequest) *clientpb.GroupResp {
	t.Helper()
	req.Caller = c
	resp, err := r.svc.Group(bg, req)
	if err != nil {
		t.Fatalf("Group: %v", err)
	}
	return resp
}

func toUID(uid string) *clientpb.SendReq {
	return &clientpb.SendReq{ToUid: uid, Cmid: "c" + strconv.FormatUint(connSeq.Add(1), 10), Body: []byte("hi")}
}

func sendReq(c *pb.Caller, req *clientpb.SendReq) *pb.SendRequest {
	return &pb.SendRequest{Caller: c, Req: req}
}
