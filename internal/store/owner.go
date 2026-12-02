package store

import (
	"context"
	"errors"
	"strings"

	"github.com/Tallinzp/goim/internal/session"
	"github.com/redis/go-redis/v9"
)

// SlotOwner returns the stored value of field <appid>:<p> in sess:{uid}
// (one HGET, no lease read: messaging spec, Send path step 1). found is
// false when the key or the field is absent. A bad uid, appid or platform is
// an error before any Redis call.
func (s *Store) SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (value string, found bool, err error) {
	if err := session.ValidUID(uid); err != nil {
		return "", false, err
	}
	f, err := session.SlotField(appid, p)
	if err != nil {
		return "", false, err
	}
	v, err := s.rdb.HGet(ctx, sessKey(uid), f).Result()
	switch {
	case errors.Is(err, redis.Nil):
		return "", false, nil
	case err != nil:
		return "", false, err
	}
	return v, true, nil
}

// SessOwners reads sess:{uid} of every uid with HGETALL in one pipeline
// (no lease read: messaging spec, Notify path 1) and returns, per uid, the
// values of the fields "<appid>:<platform>" whose appid is exactly appid.
// A uid whose read failed, or that is not a valid uid, has nil owners and
// counts in failed.
func (s *Store) SessOwners(ctx context.Context, appid string, uids []string) (owners [][]string, failed int) {
	owners = make([][]string, len(uids))
	cmds := make([]*redis.MapStringStringCmd, len(uids))
	_, _ = s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, uid := range uids {
			if session.ValidUID(uid) == nil {
				cmds[i] = p.HGetAll(ctx, sessKey(uid))
			}
		}
		return nil
	})
	for i, c := range cmds {
		if c == nil {
			failed++
			continue
		}
		m, err := c.Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			failed++
			continue
		}
		o := []string{}
		for f, v := range m {
			if a, _, ok := strings.Cut(f, ":"); ok && a == appid {
				o = append(o, v)
			}
		}
		owners[i] = o
	}
	return owners, failed
}
