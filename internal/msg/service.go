// Package msg is the messaging core's service (spec: Architecture, M3): the
// Msg RPCs the gateways call, the send-path ownership check, and the only
// importer of internal/msgstore.
package msg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config holds msg's tunables.
type Config struct {
	OwnerTTL      time.Duration // positive ownership cache entry life (30s)
	OwnerCacheMax int           // entries (1,000,000)
	SendTimeout   time.Duration // ownership + transaction (3s)
	PullTimeout   time.Duration // (3s)
	SyncTimeout   time.Duration // (3s, -sync-timeout)
	ReadTimeout   time.Duration // (3s, -read-timeout)

	FanoutTimeout  time.Duration // one fan-out's deadline (1s, -fanout-timeout)
	FanoutInflight int           // fan-outs running at once per pod (1024)
	MemberCacheMax int           // (conv, mver) member lists (100,000)
	RepairEvery    time.Duration // Repair scan interval (5s)
	RepairAge      time.Duration // Repair takes messages older than this (10s)
	RepairClaim    time.Duration // a claim older than this is taken again (30s, M9)
	RepairBatch    int           // messages per scan (100)

	InlineMax         int           // largest inline notify message, bytes (1024, -notify-inline-max)
	NotifyReadTimeout time.Duration // the sess reads of one message's notify (1s)
	NotifyQueue       int           // entries per target (4096)
	NotifyLinger      time.Duration // a batch waits this long for more entries (10ms)
	NotifyBatch       int           // entries per batch (256)
	NotifyBatchBytes  int           // bytes per batch (65,536)
	NotifyTimeout     time.Duration // one Notify RPC (1s, -notify-timeout)
	NotifyIdle        time.Duration // a target with no work this long is dropped (1m)
	NotifyInflight    int           // notify steps running at once per pod (1024)
}

// DefaultConfig returns the spec and roadmap defaults (M7).
func DefaultConfig() Config {
	return Config{OwnerTTL: 30 * time.Second, OwnerCacheMax: 1_000_000, SendTimeout: 3 * time.Second, PullTimeout: 3 * time.Second,
		SyncTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second,
		FanoutTimeout: time.Second, FanoutInflight: 1024, MemberCacheMax: 100_000,
		RepairEvery: 5 * time.Second, RepairAge: 10 * time.Second, RepairClaim: 30 * time.Second, RepairBatch: 100,
		InlineMax: 1024, NotifyReadTimeout: time.Second, NotifyQueue: 4096, NotifyLinger: 10 * time.Millisecond,
		NotifyBatch: 256, NotifyBatchBytes: 65_536, NotifyTimeout: time.Second, NotifyIdle: time.Minute, NotifyInflight: 1024}
}

// Validate requires every value to be positive.
func (c Config) Validate() error {
	var errs []error
	for name, d := range map[string]time.Duration{"OwnerTTL": c.OwnerTTL, "SendTimeout": c.SendTimeout, "PullTimeout": c.PullTimeout,
		"SyncTimeout": c.SyncTimeout, "ReadTimeout": c.ReadTimeout,
		"FanoutTimeout": c.FanoutTimeout, "NotifyReadTimeout": c.NotifyReadTimeout, "NotifyLinger": c.NotifyLinger,
		"NotifyTimeout": c.NotifyTimeout, "NotifyIdle": c.NotifyIdle, "RepairEvery": c.RepairEvery, "RepairAge": c.RepairAge, "RepairClaim": c.RepairClaim} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s %v must be positive", name, d))
		}
	}
	for name, n := range map[string]int{"OwnerCacheMax": c.OwnerCacheMax, "FanoutInflight": c.FanoutInflight,
		"MemberCacheMax": c.MemberCacheMax, "RepairBatch": c.RepairBatch, "InlineMax": c.InlineMax, "NotifyQueue": c.NotifyQueue,
		"NotifyBatch": c.NotifyBatch, "NotifyBatchBytes": c.NotifyBatchBytes, "NotifyInflight": c.NotifyInflight} {
		if n <= 0 {
			errs = append(errs, fmt.Errorf("%s %d must be positive", name, n))
		}
	}
	if c.InlineMax+256 > c.NotifyBatchBytes {
		errs = append(errs, fmt.Errorf("InlineMax %d + 256 must not exceed NotifyBatchBytes %d", c.InlineMax, c.NotifyBatchBytes))
	}
	return errors.Join(errs...)
}

// Messages is the message store (msgstore.Store).
type Messages interface {
	Send(ctx context.Context, r msgstore.SendReq) (msgstore.SendResult, error)
	Pull(ctx context.Context, r msgstore.PullReq) (msgstore.PullResult, error)
	FanOut(ctx context.Context, appid, conv string, seq int64, uids []string) error
	MarkFanned(ctx context.Context, conv string, seq int64) error
	Members(ctx context.Context, conv string, seq int64) ([]string, int64, error)
	ClaimUnfanned(ctx context.Context, age, claimTimeout time.Duration) (msgstore.Unfanned, bool, error)
	Backlog(ctx context.Context) (int64, int64, error)
	Sync(ctx context.Context, r msgstore.SyncReq) (msgstore.SyncResult, error)
	MarkRead(ctx context.Context, r msgstore.ReadReq) error
	Group(ctx context.Context, r msgstore.GroupReq) (msgstore.GroupResult, error)
	FanOutChange(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error
}

// Service implements the Msg gRPC service.
type Service struct {
	pb.UnimplementedMsgServer
	cfg    Config
	owners Owners
	msgs   Messages
	cache  *ownerCache
	m      *Metrics
	now    func() time.Time

	fanSem  chan struct{} // one token per running fan-out (FanoutInflight)
	fanWG   sync.WaitGroup
	members *memberCache

	notif     *notifier     // nil: the notify step is off
	notifySem chan struct{} // one token per running notify step (NotifyInflight)
	notifyWG  sync.WaitGroup
	stopMu    sync.Mutex // guards both flags and every fanWG.Add / notifyWG.Add
	fanStop   bool       // set by stopFanOuts: later fan-outs skip
	notifStop bool       // set by stopNotifies: later notify steps skip
}

// New returns a Service; cfg must be valid. dial nil turns the notify step
// off (msg tests that have no gateway).
func New(cfg Config, owners Owners, msgs Messages, m *Metrics, dial DialFunc) *Service {
	s := &Service{cfg: cfg, owners: owners, msgs: msgs, m: m, now: time.Now,
		cache:     &ownerCache{m: make(map[cacheKey]cacheEntry), max: cfg.OwnerCacheMax},
		fanSem:    make(chan struct{}, cfg.FanoutInflight),
		notifySem: make(chan struct{}, cfg.NotifyInflight),
		members:   &memberCache{m: make(map[memberKey][]string), max: cfg.MemberCacheMax}}
	if dial != nil {
		s.notif = newNotifier(cfg, m, dial)
	}
	return s
}

var platforms = map[pb.Platform]session.Platform{
	pb.Platform_PLATFORM_MOBILE: session.Mobile,
	pb.Platform_PLATFORM_PAD:    session.Pad,
	pb.Platform_PLATFORM_WEB:    session.Web,
	pb.Platform_PLATFORM_PC:     session.PC,
}

// checkCaller rejects an identity the gateway must never send (a gateway
// bug): it is a gRPC InvalidArgument, not a reply code.
func checkCaller(c *pb.Caller, needOwner bool) (session.Platform, error) {
	p, ok := platforms[c.GetPlatform()]
	switch {
	case c == nil:
		return "", status.Error(codes.InvalidArgument, "no caller")
	case session.ValidUID(c.GetUid()) != nil, session.ValidAppID(c.GetAppid()) != nil:
		return "", status.Errorf(codes.InvalidArgument, "bad caller uid %q or appid %q", c.GetUid(), c.GetAppid())
	case !ok:
		return "", status.Errorf(codes.InvalidArgument, "bad caller platform %v", c.GetPlatform())
	case c.GetDeviceId() == "", needOwner && c.GetOwner() == "":
		return "", status.Error(codes.InvalidArgument, "caller without device_id or owner")
	}
	return p, nil
}

// code maps a store error to a reply code (plan 1, open point 3).
func code(err error) clientpb.MsgCode {
	switch {
	case err == nil:
		return clientpb.MsgCode_MSG_CODE_OK
	case errors.Is(err, msgstore.ErrBadRequest):
		return clientpb.MsgCode_MSG_CODE_BAD_REQUEST
	case errors.Is(err, msgstore.ErrTooLarge):
		return clientpb.MsgCode_MSG_CODE_TOO_LARGE
	case errors.Is(err, msgstore.ErrNotMember):
		return clientpb.MsgCode_MSG_CODE_NOT_MEMBER
	case errors.Is(err, msgstore.ErrNotGroupOwner):
		return clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER
	}
	return clientpb.MsgCode_MSG_CODE_UNAVAILABLE
}

func codeLabel(c clientpb.MsgCode) string { return strings.TrimPrefix(c.String(), "MSG_CODE_") }

// conv returns the conversation a SendReq names (M5): exactly one of conv
// and to_uid; to_uid builds the one-to-one ID.
func conv(c *pb.Caller, r *clientpb.SendReq) (string, bool) {
	switch {
	case (r.GetConv() == "") == (r.GetToUid() == ""):
		return "", false
	case r.GetConv() != "":
		return r.GetConv(), true
	}
	id, err := msgstore.SingleConv(c.GetAppid(), c.GetUid(), r.GetToUid())
	return id, err == nil
}

// Send checks ownership, then stores the message (spec: Send path 1-3).
func (s *Service) Send(ctx context.Context, r *pb.SendRequest) (*clientpb.SendAck, error) {
	p, err := checkCaller(r.GetCaller(), true)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	ack := s.send(ctx, r.GetCaller(), p, r.GetReq())
	s.m.SendSeconds.WithLabelValues("total").Observe(time.Since(start).Seconds())
	s.m.Sends.WithLabelValues(codeLabel(ack.Code)).Inc()
	return ack, nil
}

func (s *Service) send(ctx context.Context, c *pb.Caller, p session.Platform, r *clientpb.SendReq) *clientpb.SendAck {
	id, ok := conv(c, r)
	if !ok {
		return &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_BAD_REQUEST}
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.SendTimeout)
	defer cancel()
	t := time.Now()
	oc := s.checkOwner(ctx, c, p)
	s.m.SendSeconds.WithLabelValues("owner").Observe(time.Since(t).Seconds())
	if oc != clientpb.MsgCode_MSG_CODE_OK {
		return &clientpb.SendAck{Code: oc}
	}
	t = time.Now()
	res, err := s.msgs.Send(ctx, msgstore.SendReq{AppID: c.GetAppid(), From: c.GetUid(), FromDev: c.GetDeviceId(),
		Conv: id, Cmid: r.GetCmid(), Body: r.GetBody()})
	s.m.SendSeconds.WithLabelValues("store").Observe(time.Since(t).Seconds())
	if err != nil {
		return &clientpb.SendAck{Code: code(err)}
	}
	if res.Dup {
		s.m.Dedup.Inc()
	}
	if !res.Fanned { // a new message, or a dedup hit whose fan-out did not finish (MVer 0)
		// A dedup hit notifies plain: this request's body may differ from the
		// stored one, and the stored ts is old.
		n := notice{exclude: c.GetOwner()}
		if !res.Dup {
			n.ts = res.TS
			n.msg = &clientpb.Message{From: c.GetUid(), FromDev: c.GetDeviceId(), Cmid: r.GetCmid(),
				Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: res.TS, Body: r.GetBody()}
		}
		s.startFanOut(c.GetAppid(), id, res.Seq, res.MVer, nil, n)
	}
	return &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: id, Seq: res.Seq, Ts: res.TS}
}

var kinds = map[string]clientpb.MsgKind{
	msgstore.KindUser:   clientpb.MsgKind_MSG_KIND_USER,
	msgstore.KindSystem: clientpb.MsgKind_MSG_KIND_SYSTEM,
}

// Pull returns messages after a seq (spec: Pull). It has no ownership
// check: the spec puts that on the send path; membership authorizes a read.
func (s *Service) Pull(ctx context.Context, r *pb.PullRequest) (*clientpb.PullResp, error) {
	c := r.GetCaller()
	if _, err := checkCaller(c, false); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.PullTimeout)
	defer cancel()
	q := r.GetReq()
	res, err := s.msgs.Pull(ctx, msgstore.PullReq{AppID: c.GetAppid(), UID: c.GetUid(), Conv: q.GetConv(),
		AfterSeq: q.GetAfterSeq(), Limit: int(q.GetLimit())})
	resp := &clientpb.PullResp{Code: code(err)}
	s.m.Pulls.WithLabelValues(codeLabel(resp.Code)).Inc()
	if err != nil {
		return resp, nil
	}
	resp.More = res.More
	resp.Msgs = make([]*clientpb.Message, len(res.Msgs))
	for i, m := range res.Msgs {
		resp.Msgs[i] = &clientpb.Message{Seq: m.Seq, From: m.From, FromDev: m.FromDev, Cmid: m.Cmid,
			Kind: kinds[m.Kind], Ts: m.TS, Body: m.Body}
	}
	s.m.PullMsgs.Observe(float64(len(res.Msgs)))
	return resp, nil
}
