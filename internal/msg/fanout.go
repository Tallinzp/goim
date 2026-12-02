package msg

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Tallinzp/goim/internal/msgstore"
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

// startFanOut runs fanOut on a new goroutine with its own FanoutTimeout
// (not the RPC's ctx); above FanoutInflight it counts skipped and returns,
// and Repair finishes the message.
func (s *Service) startFanOut(appid, conv string, seq, mver int64) {
	select {
	case s.fanSem <- struct{}{}:
	default:
		s.m.FanOuts.WithLabelValues("skipped").Inc()
		return
	}
	s.fanWG.Add(1)
	go func() {
		defer func() { <-s.fanSem; s.fanWG.Done() }()
		ctx, cancel := context.WithTimeout(context.Background(), s.cfg.FanoutTimeout)
		defer cancel()
		err := s.fanOut(ctx, appid, conv, seq, mver)
		switch {
		case err == nil:
			s.m.FanOuts.WithLabelValues("ok").Inc()
		case errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil:
			s.m.FanOuts.WithLabelValues("deadline").Inc()
		default:
			s.m.FanOuts.WithLabelValues("error").Inc()
			slog.Warn("fan-out", "conv", conv, "seq", seq, "err", err)
		}
	}()
}

// fanOut writes conv's entry of every member at seq, then marks the message
// fanned. Plan 4a adds the notify after it.
func (s *Service) fanOut(ctx context.Context, appid, conv string, seq, mver int64) error {
	start := time.Now()
	defer func() { s.m.FanOutSeconds.Observe(time.Since(start).Seconds()) }()
	uids, err := s.membersAt(ctx, conv, seq, mver)
	if err != nil {
		return err
	}
	if err := s.msgs.FanOut(ctx, appid, conv, seq, uids); err != nil {
		return err
	}
	return s.msgs.MarkFanned(ctx, conv, seq)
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

// WaitFanOuts waits for the running fan-out goroutines.
func (s *Service) WaitFanOuts() { s.fanWG.Wait() }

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
// unfanned messages and fans each out; it returns the number claimed.
// Repair treats a system message as a user message (plan 5 adds its
// membership effects).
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
		c, err := msgstore.ParseConv(u.Conv)
		if err == nil {
			// Not FanoutTimeout: that bounds the live path. A claim older
			// than RepairClaim is taken again, so Repair stops before it.
			fctx, cancel := context.WithTimeout(ctx, s.cfg.RepairClaim)
			err = s.fanOut(fctx, c.AppID, u.Conv, u.Seq, 0)
			cancel()
		}
		if err != nil {
			s.m.Repaired.WithLabelValues("error").Inc()
			slog.Warn("repair fan-out", "conv", u.Conv, "seq", u.Seq, "err", err)
			continue
		}
		s.m.Repaired.WithLabelValues("ok").Inc()
	}
	return done
}
