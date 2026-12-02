package store

import (
	"reflect"
	"sort"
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

func TestSessOwners(t *testing.T) {
	s, rdb := newStore(t)
	u1, u2 := testredis.UID(), testredis.UID()
	if err := rdb.HSet(ctx, sessKey(u1),
		"app:mobile", "v1", "app:pc", "v2", "app2:mobile", "v3", "app.x:web", "v4").Err(); err != nil {
		t.Fatal(err)
	}
	owners, failed := s.SessOwners(ctx, "app", []string{u1, u2, "a:b"})
	if failed != 1 || len(owners) != 3 {
		t.Fatalf("failed %d, owners %v", failed, owners)
	}
	got := append([]string(nil), owners[0]...)
	sort.Strings(got)
	if !reflect.DeepEqual(got, []string{"v1", "v2"}) {
		t.Fatalf("u1 owners %v", owners[0])
	}
	if len(owners[1]) != 0 || owners[2] != nil {
		t.Fatalf("u2 %v, bad uid %v", owners[1], owners[2])
	}
	if o, f := s.SessOwners(ctx, "app2", []string{u1}); f != 0 || !reflect.DeepEqual(o, [][]string{{"v3"}}) {
		t.Fatalf("app2: %v %d", o, f)
	}
	if o, f := s.SessOwners(ctx, "app", nil); len(o) != 0 || f != 0 {
		t.Fatalf("empty: %v %d", o, f)
	}
	if err := rdb.Close(); err != nil {
		t.Fatal(err)
	}
	if _, f := s.SessOwners(ctx, "app", []string{u1, u2}); f != 2 {
		t.Fatalf("closed: failed %d", f)
	}
}
