package msgstore

import (
	"context"
	"sort"
	"testing"

	"github.com/Tallinzp/goim/internal/testmongo"
)

// newStore returns a Store on a fresh test database with its indexes.
func newStore(t testing.TB) *Store {
	t.Helper()
	return newStoreWith(t, DefaultConfig())
}

func newStoreWith(t testing.TB, cfg Config) *Store {
	t.Helper()
	s := New(testmongo.DB(t), cfg)
	if err := s.EnsureIndexes(context.Background()); err != nil {
		t.Fatalf("EnsureIndexes: %v", err)
	}
	return s
}

// putGroupHead inserts a group head: next 0, mver 1, owner the lowest uid.
// Plan 5 adds group creation; until then group tests use this.
func putGroupHead(t testing.TB, s *Store, conv string, members map[string]int64) {
	t.Helper()
	uids := make([]string, 0, len(members))
	for u := range members {
		uids = append(uids, u)
	}
	sort.Strings(uids)
	h := head{Conv: conv, Seq: 0, Next: 0, Type: TypeGroup, Members: members, MVer: 1}
	if len(uids) > 0 {
		h.Owner = uids[0]
	}
	if _, err := s.msgs.InsertOne(context.Background(), h); err != nil {
		t.Fatalf("insert group head %s: %v", conv, err)
	}
}
