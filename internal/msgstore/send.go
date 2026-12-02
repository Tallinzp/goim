package msgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Tallinzp/goim/internal/session"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// SendReq is one user message to store.
type SendReq struct {
	AppID   string // the connection's appid
	From    string // sender uid
	FromDev string // sender device_id
	Conv    string // a conversation ID; the service (plan 2a) builds it from to_uid with SingleConv
	Cmid    string
	Body    []byte
}

// SendResult is the stored message's place in its conversation.
type SendResult struct {
	Seq    int64
	TS     int64
	Dup    bool   // a message with this {conv, from, cmid} was already stored; Seq, TS, Fanned are its own
	Fanned bool   // the stored message's fanned flag (false for a new message)
	MVer   int64  // the head's mver at this seq; 0 when Dup (plan 1, Open points 1)
	Type   string // TypeSingle or TypeGroup
}

// sendTries bounds the runs of the send transaction that a concurrent send
// can make fail with a duplicate key.
const sendTries = 3

// Send stores a user message in one transaction (spec, Send path step 2):
// a dedup hit returns the stored message; otherwise the head's next is
// incremented and the message is inserted with seq = next and
// ts = max(now, the head's last_ts).
func (s *Store) Send(ctx context.Context, r SendReq) (SendResult, error) {
	c, err := ParseConv(r.Conv)
	if err != nil {
		return SendResult{}, err
	}
	if err := session.ValidUID(r.From); err != nil {
		return SendResult{}, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	if r.Cmid == "" || len(r.Cmid) > s.cfg.MaxCmid {
		return SendResult{}, fmt.Errorf("%w: cmid of %d bytes", ErrBadRequest, len(r.Cmid))
	}
	if len(r.Body) > s.cfg.MaxBody {
		return SendResult{}, fmt.Errorf("%w: body of %d bytes", ErrTooLarge, len(r.Body))
	}
	if c.AppID != r.AppID || c.Type == TypeSingle && !c.Has(r.From) {
		return SendResult{}, fmt.Errorf("%w: %s in %s", ErrNotMember, r.From, r.Conv)
	}

	sess, err := s.msgs.Database().Client().StartSession()
	if err != nil {
		return SendResult{}, fmt.Errorf("msgstore: send: %w", err)
	}
	defer sess.EndSession(ctx)
	txn := options.Transaction().
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority())
	for try := 1; ; try++ {
		res, err := sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
			return s.sendTxn(ctx, c, r)
		}, txn)
		if err == nil {
			return res.(SendResult), nil
		}
		if errors.Is(err, ErrNotMember) {
			return SendResult{}, err
		}
		// A concurrent send won a race (the first head upsert, or the same
		// cmid): the next run sees the winner.
		if mongo.IsDuplicateKeyError(err) && try < sendTries {
			continue
		}
		return SendResult{}, fmt.Errorf("msgstore: send: %w", err)
	}
}

func (s *Store) sendTxn(ctx context.Context, c Conv, r SendReq) (SendResult, error) {
	var dup Message
	err := s.msgs.FindOne(ctx, bson.D{
		{Key: "conv", Value: c.ID}, {Key: "from", Value: r.From},
		{Key: "cmid", Value: r.Cmid}, {Key: "kind", Value: KindUser},
	}).Decode(&dup)
	if err == nil {
		return SendResult{Seq: dup.Seq, TS: dup.TS, Dup: true, Fanned: dup.Fanned, Type: c.Type}, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return SendResult{}, err
	}

	now := s.now().UnixMilli()
	filter := bson.D{{Key: "conv", Value: c.ID}, {Key: "seq", Value: 0}}
	update := bson.D{
		{Key: "$inc", Value: bson.D{{Key: "next", Value: 1}}},
		{Key: "$max", Value: bson.D{{Key: "last_ts", Value: now}}},
	}
	opts := options.FindOneAndUpdate().
		SetReturnDocument(options.After).
		SetProjection(bson.D{{Key: "next", Value: 1}, {Key: "last_ts", Value: 1}, {Key: "mver", Value: 1}, {Key: "type", Value: 1}})
	if c.Type == TypeSingle {
		update = append(update, bson.E{Key: "$setOnInsert", Value: bson.D{
			{Key: "type", Value: TypeSingle},
			{Key: "members", Value: bson.D{{Key: c.UIDs[0], Value: int64(0)}, {Key: c.UIDs[1], Value: int64(0)}}},
			{Key: "mver", Value: int64(0)},
		}})
		opts.SetUpsert(true)
	} else {
		filter = append(filter, bson.E{Key: "members." + r.From, Value: bson.D{{Key: "$exists", Value: true}}})
	}
	var h head
	err = s.msgs.FindOneAndUpdate(ctx, filter, update, opts).Decode(&h)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return SendResult{}, fmt.Errorf("%w: %s in %s", ErrNotMember, r.From, c.ID)
	}
	if err != nil {
		return SendResult{}, err
	}

	m := Message{
		Conv: c.ID, Seq: h.Next, From: r.From, FromDev: r.FromDev, Cmid: r.Cmid,
		Kind: KindUser, Body: r.Body, TS: h.LastTS,
		Exp: time.UnixMilli(h.LastTS).Add(s.cfg.Retention),
	}
	if _, err := s.msgs.InsertOne(ctx, m); err != nil {
		return SendResult{}, err
	}
	return SendResult{Seq: m.Seq, TS: m.TS, MVer: h.MVer, Type: h.Type}, nil
}
