package msg

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"google.golang.org/protobuf/proto"
)

type memberKey struct {
	conv string
	mver int64
}

// memberCache maps a group's (conv, mver) to its member list (spec, Send
// path step 4). A list at one mver never changes, so entries never expire;
// a full cache drops one arbitrary entry before a put.
type memberCache struct {
	mu  sync.Mutex
	m   map[memberKey][]string
	max int
}

func (c *memberCache) get(k memberKey) ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	u, ok := c.m[k]
	return u, ok
}

func (c *memberCache) put(k memberKey, uids []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[k]; !ok && len(c.m) >= c.max {
		for old := range c.m {
			delete(c.m, old)
			break
		}
	}
	c.m[k] = uids
}

// notice is what the notify step needs beyond (appid, conv, seq).
type notice struct {
	msg     *clientpb.Message // the stored message for inline; nil: plain (dedup redo, Repair)
	ts      int64             // the message's ts; 0 in Repair
	exclude string            // the sending connection's gw|epoch|conn_id; "" in Repair
}

// startFanOut runs fanOut on a new goroutine with its own FanoutTimeout
// (not the RPC's ctx); above FanoutInflight, or after stopFanOuts, it counts
// skipped and returns, and Repair finishes the message. After a successful
// fan-out it starts the notify step. ch is the system message's change, nil
// for a user message.
func (s *Service) startFanOut(appid, conv string, seq, mver int64, ch *clientpb.GroupChange, n notice) {
	s.stopMu.Lock()
	if s.fanStop {
		s.stopMu.Unlock()
		s.m.FanOuts.WithLabelValues("skipped").Inc()
		return
	}
	select {
	case s.fanSem <- struct{}{}:
	default:
		s.stopMu.Unlock()
		s.m.FanOuts.WithLabelValues("skipped").Inc()
		return
	}
	s.fanWG.Add(1)
	s.stopMu.Unlock()
	go func() {
		held := true
		release := func() { // the token goes back exactly once
			if held {
				held = false
				<-s.fanSem
			}
		}
		defer func() { release(); s.fanWG.Done() }()
		ctx, cancel := context.WithTimeout(context.Background(), s.cfg.FanoutTimeout)
		defer cancel()
		uids, err := s.fanOut(ctx, appid, conv, seq, mver, ch)
		switch {
		case err == nil:
			// The notify never holds a fan-out slot. A fan-out that finishes
			// during Stop still notifies: stopNotifies runs after stopFanOuts.
			release()
			s.m.FanOuts.WithLabelValues("ok").Inc()
			s.startNotify(appid, conv, seq, uids, n)
		case errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil:
			s.m.FanOuts.WithLabelValues("deadline").Inc()
		default:
			s.m.FanOuts.WithLabelValues("error").Inc()
			slog.Warn("fan-out", "conv", conv, "seq", seq, "err", err)
		}
	}()
}

// fanOut writes conv's entry of every member at seq, then marks the message
// fanned. It returns the uids it wrote, for the notify. ch set (a system
// message): FanOutChange applies the change's effects, and the uids are
// ChangeTargets (the members and the users ch names). It stays index-only:
// FanOutSeconds measures only it.
func (s *Service) fanOut(ctx context.Context, appid, conv string, seq, mver int64, ch *clientpb.GroupChange) ([]string, error) {
	start := time.Now()
	defer func() { s.m.FanOutSeconds.Observe(time.Since(start).Seconds()) }()
	uids, err := s.membersAt(ctx, conv, seq, mver)
	if err != nil {
		return nil, err
	}
	if ch == nil {
		err = s.msgs.FanOut(ctx, appid, conv, seq, uids)
		if err == nil {
			s.m.UconvWrites.WithLabelValues("fanout").Add(float64(len(uids)))
		}
	} else {
		err = s.msgs.FanOutChange(ctx, appid, conv, seq, uids, ch)
		uids = msgstore.ChangeTargets(uids, ch)
		if err == nil {
			s.m.UconvWrites.WithLabelValues("change").Add(float64(len(uids)))
		}
	}
	if err != nil {
		return nil, err
	}
	if err := s.msgs.MarkFanned(ctx, conv, seq); err != nil {
		return nil, err
	}
	return uids, nil
}

// startNotify runs notify on a new goroutine behind notifySem
// (NotifyInflight); full or stopping counts notify_msgs_total{skipped} and
// returns. A notify problem never changes the fan-out's result.
func (s *Service) startNotify(appid, conv string, seq int64, uids []string, n notice) {
	if s.notif == nil {
		return
	}
	s.stopMu.Lock()
	if s.notifStop {
		s.stopMu.Unlock()
		s.m.NotifyMsgs.WithLabelValues("skipped").Inc()
		return
	}
	select {
	case s.notifySem <- struct{}{}:
	default:
		s.stopMu.Unlock()
		s.m.NotifyMsgs.WithLabelValues("skipped").Inc()
		return
	}
	s.notifyWG.Add(1)
	s.stopMu.Unlock()
	go func() {
		defer func() { <-s.notifySem; s.notifyWG.Done() }()
		s.notify(appid, conv, seq, uids, n)
	}()
}

// notify reads the members' sessions and queues one entry per online device
// of the message's appid, except the sending connection. It never blocks on
// a queue.
func (s *Service) notify(appid, conv string, seq int64, uids []string, n notice) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.NotifyReadTimeout)
	owners, failed := s.owners.SessOwners(ctx, appid, uids)
	cancel()
	if failed > 0 {
		s.m.NotifySessErrors.Add(float64(failed))
	}
	nm := &pb.NotifyMsg{Conv: conv, Seq: seq, Ts: n.ts}
	if n.msg != nil && proto.Size(n.msg) <= s.cfg.InlineMax {
		inline := proto.Clone(n.msg).(*clientpb.Message)
		inline.Seq = seq
		nm.Msg = inline
		s.m.NotifyMsgs.WithLabelValues("inline").Inc()
	} else {
		s.m.NotifyMsgs.WithLabelValues("plain").Inc()
	}
	m := &notifyMsg{pb: nm, size: proto.Size(nm) + 8}
	for i, uid := range uids {
		for _, v := range owners[i] {
			e, err := session.Decode(v)
			if err != nil || session.Owner(e.Gateway, e.Epoch, e.ConnID) == n.exclude {
				continue
			}
			s.notif.enqueue(notifyRef{gw: e.Gateway, epoch: e.Epoch}, notifyEntry{connID: e.ConnID, uid: uid, m: m})
		}
	}
	s.m.NotifySeconds.Observe(time.Since(start).Seconds())
}

// membersAt returns the uids that may read seq. A group with a known mver
// uses the cache; a list is cached only when the head's mver is the asked
// one (a later mver may hold members who joined after seq).
func (s *Service) membersAt(ctx context.Context, conv string, seq, mver int64) ([]string, error) {
	cacheable := mver > 0 && strings.HasPrefix(conv, "g:")
	k := memberKey{conv, mver}
	if cacheable {
		if uids, ok := s.members.get(k); ok {
			s.m.MemberCache.WithLabelValues("hit").Inc()
			return uids, nil
		}
		s.m.MemberCache.WithLabelValues("miss").Inc()
	}
	uids, hver, err := s.msgs.Members(ctx, conv, seq)
	if err != nil {
		return nil, err
	}
	if cacheable && hver == mver {
		s.members.put(k, uids)
	}
	return uids, nil
}

// WaitFanOuts waits for the running fan-out goroutines (tests).
func (s *Service) WaitFanOuts() { s.fanWG.Wait() }

// stopFanOuts sets fanStop and waits for the running fan-outs; they still
// start their notify steps. Each flag and its WaitGroup's Add share stopMu,
// which is released before the wait, so no Add runs after a wait begins.
func (s *Service) stopFanOuts() {
	s.stopMu.Lock()
	s.fanStop = true
	s.stopMu.Unlock()
	s.fanWG.Wait()
}

// stopNotifies sets notifStop, waits for the running notify steps (at most
// NotifyReadTimeout), then closes the notifier, which sends what is queued
// first. Call it after stopFanOuts and after Repair ended: nothing else
// starts a notify step.
func (s *Service) stopNotifies() {
	s.stopMu.Lock()
	s.notifStop = true
	s.stopMu.Unlock()
	s.notifyWG.Wait()
	if s.notif != nil {
		s.notif.close()
	}
}

// RunRepair runs repairOnce every RepairEvery until ctx ends (M9).
func (s *Service) RunRepair(ctx context.Context) {
	t := time.NewTicker(s.cfg.RepairEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.repairOnce(ctx)
		}
	}
}

// repairOnce sets the backlog gauges, then claims up to RepairBatch old
// unfanned messages and fans each out; it returns the number claimed. A
// system message is fanned out with the change its body holds; a body that
// does not decode counts bad_body and is fanned out as a user message, so it
// is marked fanned and never claimed again.
func (s *Service) repairOnce(ctx context.Context) int {
	n, oldest, err := s.msgs.Backlog(ctx)
	if err != nil {
		slog.Warn("repair backlog", "err", err)
	} else {
		s.m.RepairBacklog.Set(float64(n))
		age := 0.0
		if oldest > 0 {
			age = max(time.Since(time.UnixMilli(oldest)).Seconds(), 0)
		}
		s.m.RepairOldest.Set(age)
	}
	done := 0
	for done < s.cfg.RepairBatch && ctx.Err() == nil {
		u, ok, err := s.msgs.ClaimUnfanned(ctx, s.cfg.RepairAge, s.cfg.RepairClaim)
		if err != nil {
			slog.Warn("repair claim", "err", err)
			break
		}
		if !ok {
			break
		}
		done++
		result := "ok"
		c, err := msgstore.ParseConv(u.Conv)
		if err == nil {
			var ch *clientpb.GroupChange
			if u.Kind == msgstore.KindSystem {
				if ch, err = msgstore.DecodeChange(u.Body); err != nil {
					slog.Warn("repair: bad system body", "conv", u.Conv, "seq", u.Seq, "err", err)
					result, ch, err = "bad_body", nil, nil
				}
			}
			// Not FanoutTimeout: that bounds the live path. A claim older
			// than RepairClaim is taken again, so Repair stops before it.
			fctx, cancel := context.WithTimeout(ctx, s.cfg.RepairClaim)
			var uids []string
			uids, err = s.fanOut(fctx, c.AppID, u.Conv, u.Seq, 0, ch)
			cancel()
			if err == nil {
				s.startNotify(c.AppID, u.Conv, u.Seq, uids, notice{})
			}
		}
		if err != nil {
			s.m.Repaired.WithLabelValues("error").Inc()
			slog.Warn("repair fan-out", "conv", u.Conv, "seq", u.Seq, "err", err)
			continue
		}
		s.m.Repaired.WithLabelValues(result).Inc()
	}
	return done
}
