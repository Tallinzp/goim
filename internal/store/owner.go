package store

import (
	"context"
	"errors"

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
