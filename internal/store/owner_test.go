package store

import (
	"testing"

	"github.com/Tallinzp/goim/internal/session"
	"github.com/Tallinzp/goim/internal/testredis"
)

func TestSlotOwner(t *testing.T) {
	s, rdb := newStore(t)
	uid := testredis.UID()
	if v, found, err := s.SlotOwner(ctx, uid, "im", session.Mobile); err != nil || found || v != "" {
		t.Fatalf("no key: %q %v %v", v, found, err)
	}
	if err := rdb.HSet(ctx, sessKey(uid), field, "gw-1|1|2|d|1|1|1").Err(); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.SlotOwner(ctx, uid, "im", session.Mobile); err != nil || !found || v != "gw-1|1|2|d|1|1|1" {
		t.Fatalf("field set: %q %v %v", v, found, err)
	}
	if _, found, err := s.SlotOwner(ctx, uid, "im", session.Web); err != nil || found {
		t.Fatalf("other field: %v %v", found, err)
	}
	if _, _, err := s.SlotOwner(ctx, "a:b", "im", session.Mobile); err == nil {
		t.Fatal("bad uid accepted")
	}
	if _, _, err := s.SlotOwner(ctx, uid, "im", session.Platform("tv")); err == nil {
		t.Fatal("bad platform accepted")
	}
}
