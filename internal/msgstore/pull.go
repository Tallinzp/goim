package msgstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/Tallinzp/goim/internal/session"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// PullReq asks for a conversation's messages after a seq.
type PullReq struct {
	AppID    string
	UID      string
	Conv     string
	AfterSeq int64 // below 0 counts as 0
	Limit    int   // 0 or less, or above MaxPullLimit: MaxPullLimit
}

// PullResult is one page of messages.
type PullResult struct {
	Msgs []Message // in seq order
	More bool      // messages after the last one returned exist
}

// Pull returns the messages with seq > max(AfterSeq, join − 1) in seq order,
// at most Limit and at most MaxPullBytes of documents, but always at least
// one when there is one (spec, Sync, pull and read position). Only a member
// may pull; the membership read is exact.
func (s *Store) Pull(ctx context.Context, r PullReq) (PullResult, error) {
	c, err := ParseConv(r.Conv)
	if err != nil {
		return PullResult{}, err
	}
	if err := session.ValidUID(r.UID); err != nil {
		return PullResult{}, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	if c.AppID != r.AppID || c.Type == TypeSingle && !c.Has(r.UID) {
		return PullResult{}, fmt.Errorf("%w: %s in %s", ErrNotMember, r.UID, r.Conv)
	}
	limit := r.Limit
	if limit <= 0 || limit > s.cfg.MaxPullLimit {
		limit = s.cfg.MaxPullLimit
	}

	join, found, err := s.memberJoin(ctx, c, r.UID)
	if err != nil {
		return PullResult{}, fmt.Errorf("msgstore: pull: %w", err)
	}
	if !found {
		if c.Type == TypeSingle {
			return PullResult{}, nil // nothing was sent yet: a one-to-one head has both users
		}
		return PullResult{}, fmt.Errorf("%w: %s in %s", ErrNotMember, r.UID, r.Conv)
	}
	from := max(r.AfterSeq, join-1, 0)

	cur, err := s.msgs.Find(ctx,
		bson.D{{Key: "conv", Value: c.ID}, {Key: "seq", Value: bson.D{{Key: "$gt", Value: from}}}},
		options.Find().SetSort(bson.D{{Key: "seq", Value: 1}}).SetLimit(int64(limit)+1))
	if err != nil {
		return PullResult{}, fmt.Errorf("msgstore: pull: %w", err)
	}
	defer cur.Close(ctx)
	var res PullResult
	size := 0
	for cur.Next(ctx) {
		size += len(cur.Current)
		if len(res.Msgs) == limit || len(res.Msgs) > 0 && size > s.cfg.MaxPullBytes {
			res.More = true
			break
		}
		var m Message
		if err := cur.Decode(&m); err != nil {
			return PullResult{}, fmt.Errorf("msgstore: pull: %w", err)
		}
		res.Msgs = append(res.Msgs, m)
	}
	if err := cur.Err(); err != nil {
		return PullResult{}, fmt.Errorf("msgstore: pull: %w", err)
	}
	return res, nil
}

// memberJoin reads uid's join from c's head (exact). found is false when
// there is no head or uid is not in its members.
func (s *Store) memberJoin(ctx context.Context, c Conv, uid string) (join int64, found bool, err error) {
	var h head
	err = s.msgs.FindOne(ctx, bson.D{{Key: "conv", Value: c.ID}, {Key: "seq", Value: 0}},
		options.FindOne().SetProjection(bson.D{{Key: "members." + uid, Value: 1}})).Decode(&h)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	join, found = h.Members[uid]
	return join, found, nil
}

// MarkFanned sets fanned: true on the message {conv, seq}.
func (s *Store) MarkFanned(ctx context.Context, conv string, seq int64) error {
	if seq <= 0 {
		return fmt.Errorf("%w: seq %d", ErrBadRequest, seq)
	}
	_, err := s.msgs.UpdateOne(ctx, bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: seq}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "fanned", Value: true}}}})
	if err != nil {
		return fmt.Errorf("msgstore: mark fanned: %w", err)
	}
	return nil
}
