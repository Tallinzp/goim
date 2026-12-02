package msgstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sort"
	"testing"

	"github.com/Tallinzp/goim/internal/testmongo"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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

// uid returns a random uid ("u" and 12 hex), so tests need no cleanup.
func uid() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return "u" + hex.EncodeToString(b)
}

// single returns a new one-to-one conversation of appid "app" and its two uids.
func single(t testing.TB) (conv, a, b string) {
	t.Helper()
	a, b = uid(), uid()
	if b < a {
		a, b = b, a
	}
	conv, err := SingleConv("app", a, b)
	if err != nil {
		t.Fatal(err)
	}
	return conv, a, b
}

// group returns a new group conversation ID of appid "app".
func group(t testing.TB) string {
	t.Helper()
	conv, err := GroupConv("app", bson.NewObjectID())
	if err != nil {
		t.Fatal(err)
	}
	return conv
}

// getHead reads conv's head; ok is false when there is none.
func getHead(t testing.TB, s *Store, conv string) (h head, ok bool) {
	t.Helper()
	err := s.msgs.FindOne(context.Background(), bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: 0}}).Decode(&h)
	if err == mongo.ErrNoDocuments {
		return h, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return h, true
}

// countMsgs counts the documents of conv that match filter (besides conv).
func countMsgs(t testing.TB, s *Store, conv string, filter bson.D) int64 {
	t.Helper()
	n, err := s.msgs.CountDocuments(context.Background(), append(bson.D{{Key: "conv", Value: conv}}, filter...))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// send sends body with a fresh cmid and fails t on an error.
func send(t testing.TB, s *Store, conv, from string, body []byte) SendResult {
	t.Helper()
	r, err := s.Send(context.Background(), SendReq{AppID: "app", From: from, FromDev: "d-" + from, Conv: conv, Cmid: uid(), Body: body})
	if err != nil {
		t.Fatalf("Send(%s from %s): %v", conv, from, err)
	}
	return r
}
