// Package msgstore is the messaging core's only access path to MongoDB (M3):
// the msgs collection, which holds each conversation's messages and its head
// document (spec, Data model). The gateway must never import it; the layer
// test that checks this comes in plan 2a.
package msgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Errors a caller maps to a client error code; any other error is the
// driver's (UNAVAILABLE).
var (
	ErrBadRequest = errors.New("msgstore: bad request")
	ErrTooLarge   = errors.New("msgstore: too large")
	ErrNotMember  = errors.New("msgstore: not a member")

	ErrNotGroupOwner = errors.New("msgstore: not the group owner")
)

// Config holds the store's limits.
type Config struct {
	Retention      time.Duration // exp = ts + Retention; default 30 * 24h
	MaxBody        int           // default 6144
	MaxCmid        int           // default 64
	MaxPullBytes   int           // default 32768
	MaxPullLimit   int           // default 100; also the limit when a request gives 0 or less
	MaxSyncBytes   int           // default 32768; a sync page's size, counted as len(conv) + 64 per entry
	MaxSyncEntries int           // default 512; a sync page's entries

	MaxGroupMembers int // default 500
	MaxGroupUIDs    int // default 100: uids in one request
	MaxGroupFormer  int // default 500: former entries per head

	// OnRetry is called once per transaction run beyond the first and once
	// per repeated commit (see CommandMonitor), with an Op* and a Retry*
	// value. nil: not counted. DefaultConfig leaves it nil.
	OnRetry func(op, cause string)
}

// DefaultConfig returns the spec's limits.
func DefaultConfig() Config {
	return Config{
		Retention:      30 * 24 * time.Hour,
		MaxBody:        6144,
		MaxCmid:        64,
		MaxPullBytes:   32768,
		MaxPullLimit:   100,
		MaxSyncBytes:   32768,
		MaxSyncEntries: 512,

		MaxGroupMembers: 500,
		MaxGroupUIDs:    100,
		MaxGroupFormer:  500,
	}
}

// Store reads and writes the msgs and uconv collections.
type Store struct {
	msgs  *mongo.Collection
	uconv *mongo.Collection
	cfg   Config
	now   func() time.Time
}

// New returns a Store on db's msgs and uconv collections, with write concern
// and read concern majority.
func New(db *mongo.Database, cfg Config) *Store {
	opts := options.Collection().
		SetWriteConcern(writeconcern.Majority()).
		SetReadConcern(readconcern.Majority())
	return &Store{msgs: db.Collection("msgs", opts), uconv: db.Collection("uconv", opts), cfg: cfg, now: time.Now}
}

// EnsureIndexes creates the spec's indexes on msgs; on mongos it then shards
// msgs by {conv: 1} and uconv by {_id: "hashed"} (spec, Data model). It is
// idempotent. The indexes come first, so {conv: 1, seq: 1} serves as the
// shard key's index and msgs needs no {conv: 1} index of its own.
func (s *Store) EnsureIndexes(ctx context.Context) error {
	_, err := s.msgs.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "conv", Value: 1}, {Key: "seq", Value: 1}},
			Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "conv", Value: 1}, {Key: "from", Value: 1}, {Key: "cmid", Value: 1}},
			Options: options.Index().SetUnique(true).
				SetPartialFilterExpression(bson.D{{Key: "kind", Value: KindUser}})},
		{Keys: bson.D{{Key: "exp", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(0)},
		{Keys: bson.D{{Key: "fanned", Value: 1}, {Key: "ts", Value: 1}},
			Options: options.Index().SetPartialFilterExpression(bson.D{{Key: "fanned", Value: false}})},
	})
	if err != nil {
		return fmt.Errorf("msgstore: create indexes: %w", err)
	}
	admin := s.msgs.Database().Client().Database("admin")
	var hello struct {
		Msg string `bson:"msg"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("msgstore: hello: %w", err)
	}
	if hello.Msg != "isdbgrid" { // not mongos: a replica set
		return nil
	}
	for _, x := range []struct {
		coll *mongo.Collection
		key  bson.D
	}{
		{s.msgs, bson.D{{Key: "conv", Value: 1}}},
		{s.uconv, bson.D{{Key: "_id", Value: "hashed"}}},
	} {
		ns := x.coll.Database().Name() + "." + x.coll.Name()
		err := admin.RunCommand(ctx, bson.D{{Key: "shardCollection", Value: ns}, {Key: "key", Value: x.key}}).Err()
		if err != nil {
			return fmt.Errorf("msgstore: shard %s: %w", x.coll.Name(), err)
		}
	}
	return nil
}

// Message kinds.
const (
	KindUser   = "user"
	KindSystem = "system"
)

// Message is a message document (seq ≥ 1).
type Message struct {
	Conv    string    `bson:"conv"`
	Seq     int64     `bson:"seq"`
	From    string    `bson:"from"`
	FromDev string    `bson:"from_dev"`
	Cmid    string    `bson:"cmid,omitempty"` // empty for KindSystem
	Kind    string    `bson:"kind"`
	Body    []byte    `bson:"body"`
	TS      int64     `bson:"ts"`
	Fanned  bool      `bson:"fanned"`
	Exp     time.Time `bson:"exp"`
}

// head is a conversation's head document (seq 0). Plan 5 writes group heads.
type head struct {
	Conv    string            `bson:"conv"`
	Seq     int64             `bson:"seq"`
	Next    int64             `bson:"next"`
	LastTS  int64             `bson:"last_ts"`
	Type    string            `bson:"type"`
	Members map[string]int64  `bson:"members"` // uid → join
	Owner   string            `bson:"owner,omitempty"`
	MVer    int64             `bson:"mver"`
	Former  map[string]Former `bson:"former,omitempty"` // uid → its last membership; group only
}

// Former is a former member's last membership (spec, Data model).
type Former struct {
	Join int64 `bson:"join"`
	Left int64 `bson:"left"`
}
