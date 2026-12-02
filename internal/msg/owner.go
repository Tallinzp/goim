package msg

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/session"
)

// Owners is the session reads (store.Store.SlotOwner, store.Store.SessOwners).
type Owners interface {
	SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (string, bool, error)
	// SessOwners returns, per uid, the owner values of its sessions of appid;
	// failed counts the uids whose read failed (nil owners).
	SessOwners(ctx context.Context, appid string, uids []string) ([][]string, int)
}

type cacheKey struct {
	uid, appid string
	p          session.Platform
}

type cacheEntry struct {
	owner string
	exp   time.Time
}

// ownerCache holds positive ownership results only (M7): a hit needs an
// equal owner string and an unexpired entry.
type ownerCache struct {
	mu  sync.Mutex
	m   map[cacheKey]cacheEntry
	max int
}

func (c *ownerCache) hit(k cacheKey, owner string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	return ok && e.owner == owner && now.Before(e.exp)
}

// put stores owner for k; a new key is skipped when the cache is full.
func (c *ownerCache) put(k cacheKey, owner string, exp time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[k]; !ok && len(c.m) >= c.max {
		return
	}
	c.m[k] = cacheEntry{owner, exp}
}

func (c *ownerCache) sweep(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.m {
		if !now.Before(e.exp) {
			delete(c.m, k)
		}
	}
}

func (c *ownerCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

// checkOwner applies the ownership rule (spec: Send path step 1): the slot
// field must hold this connection. One HGET, no lease read; only a positive
// result is cached. p is c's platform, already checked.
func (s *Service) checkOwner(ctx context.Context, c *pb.Caller, p session.Platform) clientpb.MsgCode {
	k := cacheKey{c.GetUid(), c.GetAppid(), p}
	if s.cache.hit(k, c.GetOwner(), s.now()) {
		s.m.OwnerCache.WithLabelValues("hit").Inc()
		return clientpb.MsgCode_MSG_CODE_OK
	}
	s.m.OwnerCache.WithLabelValues("miss").Inc()
	v, found, err := s.owners.SlotOwner(ctx, c.GetUid(), c.GetAppid(), p)
	switch {
	case err != nil:
		return clientpb.MsgCode_MSG_CODE_UNAVAILABLE
	case !found:
		return clientpb.MsgCode_MSG_CODE_OWNER_MISSING
	case !strings.HasPrefix(v, c.GetOwner()+"|"):
		return clientpb.MsgCode_MSG_CODE_NOT_OWNER
	}
	s.cache.put(k, c.GetOwner(), s.now().Add(s.cfg.OwnerTTL))
	return clientpb.MsgCode_MSG_CODE_OK
}

// SweepOwners removes expired cache entries once per second until ctx ends.
func (s *Service) SweepOwners(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.cache.sweep(s.now())
		}
	}
}
