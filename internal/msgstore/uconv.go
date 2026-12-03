package msgstore

import (
	"context"
	"fmt"

	"github.com/Tallinzp/goim/internal/session"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Entry is one conversation in a user's index (spec, Data model: uconv).
type Entry struct {
	Conv string `bson:"-"` // the field name in convs
	Last int64  `bson:"last"`
	Read int64  `bson:"read"`
	Join int64  `bson:"join"`
	Left int64  `bson:"left"`
	V    int64  `bson:"v"`
}

// Active reports whether the user is in the conversation: left is absent
// (0, as a seq starts at 1) or older than the last join.
func (e Entry) Active() bool { return e.Left == 0 || e.Left < e.Join }

// UconvID returns the _id of uid's uconv document in appid.
func UconvID(appid, uid string) string { return appid + ":" + uid }

// entryUpdate returns the update pipeline that steps the document's ver and
// sets each of conv's named fields to max(field, value), and v to the new
// ver. conv is a field name, never part of a dotted path: it may contain
// '.' (plan 1, Open point 2).
func entryUpdate(conv string, fields bson.D) mongo.Pipeline {
	set := bson.D{}
	for _, f := range fields {
		set = append(set, bson.E{Key: f.Key, Value: bson.D{{Key: "$max", Value: bson.A{"$$e." + f.Key, f.Value}}}})
	}
	set = append(set, bson.E{Key: "v", Value: "$ver"})
	entry := bson.D{{Key: "$ifNull", Value: bson.A{
		bson.D{{Key: "$getField", Value: bson.D{
			{Key: "field", Value: bson.D{{Key: "$literal", Value: conv}}},
			{Key: "input", Value: "$convs"},
		}}},
		bson.D{},
	}}}
	return mongo.Pipeline{
		{{Key: "$set", Value: bson.D{{Key: "ver", Value: bson.D{{Key: "$add", Value: bson.A{
			bson.D{{Key: "$ifNull", Value: bson.A{"$ver", int64(0)}}}, int64(1)}}}}}}},
		{{Key: "$set", Value: bson.D{{Key: "convs", Value: bson.D{{Key: "$setField", Value: bson.D{
			{Key: "field", Value: bson.D{{Key: "$literal", Value: conv}}},
			{Key: "input", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$convs", bson.D{}}}}},
			{Key: "value", Value: bson.D{{Key: "$let", Value: bson.D{
				{Key: "vars", Value: bson.D{{Key: "e", Value: entry}}},
				{Key: "in", Value: bson.D{{Key: "$mergeObjects", Value: bson.A{"$$e", set}}}},
			}}}},
		}}}}}}},
	}
}

// FanOut sets last = max(last, seq) on conv's entry of every uid, one
// unordered bulk write of upserts; any failed write is an error.
func (s *Store) FanOut(ctx context.Context, appid, conv string, seq int64, uids []string) error {
	update := entryUpdate(conv, bson.D{{Key: "last", Value: seq}})
	return s.fanOut(ctx, appid, uids, func(string) mongo.Pipeline { return update })
}

// fanOut applies update(uid) to the uconv document of every uid, one
// unordered bulk write of upserts; any failed write is an error.
func (s *Store) fanOut(ctx context.Context, appid string, uids []string, update func(uid string) mongo.Pipeline) error {
	if len(uids) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, len(uids))
	for i, u := range uids {
		models[i] = mongo.NewUpdateOneModel().
			SetFilter(bson.D{{Key: "_id", Value: UconvID(appid, u)}}).
			SetUpdate(update(u)).SetUpsert(true)
	}
	if _, err := s.uconv.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false)); err != nil {
		return fmt.Errorf("msgstore: fan out: %w", err)
	}
	return nil
}

// ReadReq is a user's read position in a conversation.
type ReadReq struct {
	AppID string
	UID   string
	Conv  string
	Seq   int64
}

// MarkRead sets read = max(read, Seq) on the caller's entry (upsert).
// Seq ≤ 0: ErrBadRequest. Only a member may mark: one-to-one by the ID,
// group by the head's members (exact; a former member may not);
// otherwise ErrNotMember.
func (s *Store) MarkRead(ctx context.Context, r ReadReq) error {
	c, err := ParseConv(r.Conv)
	if err != nil {
		return err
	}
	if err := session.ValidUID(r.UID); err != nil {
		return fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	if r.Seq <= 0 {
		return fmt.Errorf("%w: seq %d", ErrBadRequest, r.Seq)
	}
	if c.AppID != r.AppID || c.Type == TypeSingle && !c.Has(r.UID) {
		return fmt.Errorf("%w: %s in %s", ErrNotMember, r.UID, r.Conv)
	}
	if c.Type == TypeGroup {
		_, left, found, err := s.memberRange(ctx, c, r.UID)
		if err != nil {
			return fmt.Errorf("msgstore: mark read: %w", err)
		}
		if !found || left != 0 { // a former member may pull, not mark read
			return fmt.Errorf("%w: %s in %s", ErrNotMember, r.UID, r.Conv)
		}
	}
	_, err = s.uconv.UpdateOne(ctx, bson.D{{Key: "_id", Value: UconvID(r.AppID, r.UID)}},
		entryUpdate(c.ID, bson.D{{Key: "read", Value: r.Seq}}), options.UpdateOne().SetUpsert(true))
	if err != nil {
		return fmt.Errorf("msgstore: mark read: %w", err)
	}
	return nil
}

// SyncReq asks for a user's index entries changed after Ver.
type SyncReq struct {
	AppID string
	UID   string
	Ver   int64
}

// SyncResult is one page of a user's index.
type SyncResult struct {
	Entries []Entry // v > Ver, by v
	More    bool    // entries after the last one returned exist
	Ver     int64   // the document's ver; 0 when there is no document
}

// syncEntryBytes bounds the protobuf size of an entry besides its conv ID.
const syncEntryBytes = 64

// Sync returns the entries with v > Ver in v order, at most MaxSyncEntries
// and MaxSyncBytes, but always at least one when there is one (spec, Sync,
// pull and read position).
func (s *Store) Sync(ctx context.Context, r SyncReq) (SyncResult, error) {
	filter := bson.D{{Key: "$filter", Value: bson.D{
		{Key: "input", Value: bson.D{{Key: "$objectToArray", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$convs", bson.D{}}}}}}},
		{Key: "cond", Value: bson.D{{Key: "$gt", Value: bson.A{"$$this.v.v", r.Ver}}}},
	}}}
	pipe := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: UconvID(r.AppID, r.UID)}}}},
		{{Key: "$project", Value: bson.D{
			{Key: "ver", Value: 1},
			{Key: "e", Value: bson.D{{Key: "$slice", Value: bson.A{
				bson.D{{Key: "$sortArray", Value: bson.D{{Key: "input", Value: filter}, {Key: "sortBy", Value: bson.D{{Key: "v.v", Value: 1}}}}}},
				s.cfg.MaxSyncEntries + 1,
			}}}},
		}}},
	}
	cur, err := s.uconv.Aggregate(ctx, pipe)
	if err != nil {
		return SyncResult{}, fmt.Errorf("msgstore: sync: %w", err)
	}
	defer cur.Close(ctx)
	var doc struct {
		Ver int64 `bson:"ver"`
		E   []struct {
			K string `bson:"k"`
			V Entry  `bson:"v"`
		} `bson:"e"`
	}
	if !cur.Next(ctx) {
		if err := cur.Err(); err != nil {
			return SyncResult{}, fmt.Errorf("msgstore: sync: %w", err)
		}
		return SyncResult{}, nil
	}
	if err := cur.Decode(&doc); err != nil {
		return SyncResult{}, fmt.Errorf("msgstore: sync: %w", err)
	}
	res := SyncResult{Ver: doc.Ver}
	size := 0
	for _, kv := range doc.E {
		size += len(kv.K) + syncEntryBytes
		if len(res.Entries) == s.cfg.MaxSyncEntries || len(res.Entries) > 0 && size > s.cfg.MaxSyncBytes {
			res.More = true
			break
		}
		e := kv.V
		e.Conv = kv.K
		res.Entries = append(res.Entries, e)
	}
	return res, nil
}
