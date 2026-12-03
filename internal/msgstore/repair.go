package msgstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Members returns the uids that may read seq: one-to-one, the two uids of
// the ID (no read); group, the head's members with join ≤ seq (sorted), and
// the head's mver. A group without a head: no uids, no error.
func (s *Store) Members(ctx context.Context, conv string, seq int64) (uids []string, mver int64, err error) {
	c, err := ParseConv(conv)
	if err != nil {
		return nil, 0, err
	}
	if c.Type == TypeSingle {
		return []string{c.UIDs[0], c.UIDs[1]}, 0, nil
	}
	var h head
	err = s.msgs.FindOne(ctx, bson.D{{Key: "conv", Value: c.ID}, {Key: "seq", Value: 0}},
		options.FindOne().SetProjection(bson.D{{Key: "members", Value: 1}, {Key: "mver", Value: 1}})).Decode(&h)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("msgstore: members: %w", err)
	}
	for u, join := range h.Members {
		if join <= seq {
			uids = append(uids, u)
		}
	}
	sort.Strings(uids)
	return uids, h.MVer, nil
}

// Unfanned is a message whose fan-out Repair must finish.
type Unfanned struct {
	Conv string `bson:"conv"`
	Seq  int64  `bson:"seq"`
	Kind string `bson:"kind"`
	Body []byte `bson:"body"` // a system message's GroupChange (the claim projects it)
}

// ClaimUnfanned claims the oldest message with fanned false, ts < now − age,
// and claim absent or < now − claimTimeout, by setting claim = now (ms).
// ok is false when there is none.
func (s *Store) ClaimUnfanned(ctx context.Context, age, claimTimeout time.Duration) (u Unfanned, ok bool, err error) {
	now := s.now().UnixMilli()
	filter := bson.D{
		{Key: "fanned", Value: false},
		{Key: "ts", Value: bson.D{{Key: "$lt", Value: now - age.Milliseconds()}}},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "claim", Value: bson.D{{Key: "$exists", Value: false}}}},
			bson.D{{Key: "claim", Value: bson.D{{Key: "$lt", Value: now - claimTimeout.Milliseconds()}}}},
		}},
	}
	err = s.msgs.FindOneAndUpdate(ctx, filter,
		bson.D{{Key: "$set", Value: bson.D{{Key: "claim", Value: now}}}},
		options.FindOneAndUpdate().SetSort(bson.D{{Key: "ts", Value: 1}}).
			SetProjection(bson.D{{Key: "conv", Value: 1}, {Key: "seq", Value: 1}, {Key: "kind", Value: 1}, {Key: "body", Value: 1}})).Decode(&u)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return Unfanned{}, false, nil
	}
	if err != nil {
		return Unfanned{}, false, fmt.Errorf("msgstore: claim unfanned: %w", err)
	}
	return u, true, nil
}

// Backlog counts fanned:false messages and returns the oldest ts (0: none).
func (s *Store) Backlog(ctx context.Context) (n int64, oldestTS int64, err error) {
	filter := bson.D{{Key: "fanned", Value: false}}
	n, err = s.msgs.CountDocuments(ctx, filter)
	if err != nil || n == 0 {
		if err != nil {
			err = fmt.Errorf("msgstore: backlog: %w", err)
		}
		return 0, 0, err
	}
	var m struct {
		TS int64 `bson:"ts"`
	}
	err = s.msgs.FindOne(ctx, filter, options.FindOne().SetSort(bson.D{{Key: "ts", Value: 1}}).
		SetProjection(bson.D{{Key: "ts", Value: 1}})).Decode(&m)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return n, 0, nil // fanned between the two reads
	}
	if err != nil {
		return 0, 0, fmt.Errorf("msgstore: backlog: %w", err)
	}
	return n, m.TS, nil
}
