package msgstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/session"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"google.golang.org/protobuf/proto"
)

// GroupReq is one membership change.
type GroupReq struct {
	AppID    string
	Actor    string // the caller's uid
	ActorDev string // the caller's device_id
	Op       clientpb.GroupOp
	Conv     string   // ADD, LEAVE, REMOVE
	UIDs     []string // CREATE, ADD: the users to add; REMOVE: exactly one, the user to remove
	Cmid     string   // CREATE only, 1..MaxCmid bytes
}

// GroupResult is the change's system message. Seq 0: nothing changed (no
// message, no fan-out).
type GroupResult struct {
	Conv          string
	Seq, TS, MVer int64                 // MVer: the head's mver after the change; 0 when Dup
	Members       []string              // after the change, sorted; nil when Dup or Seq 0
	Change        *clientpb.GroupChange // the system message body; nil when Seq 0
	Dup           bool                  // CREATE resent: the group exists; Seq 1, its TS, its Fanned
	Fanned        bool
}

// Group applies one membership change in one transaction (spec: Groups):
// it changes the head and inserts the system message that records the
// change, with seq = next and ts = max(now, the head's last_ts).
func (s *Store) Group(ctx context.Context, r GroupReq) (GroupResult, error) {
	conv, uids, err := s.checkGroup(r)
	if err != nil {
		return GroupResult{}, err
	}

	sess, err := s.msgs.Database().Client().StartSession()
	if err != nil {
		return GroupResult{}, fmt.Errorf("msgstore: group: %w", err)
	}
	defer sess.EndSession(ctx)
	txn := options.Transaction().
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority())
	for try := 1; ; try++ {
		res, err := sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
			return s.groupTxn(ctx, conv, r, uids)
		}, txn)
		if err == nil {
			return res.(GroupResult), nil
		}
		for _, e := range []error{ErrBadRequest, ErrTooLarge, ErrNotMember, ErrNotGroupOwner} {
			if errors.Is(err, e) {
				return GroupResult{}, err
			}
		}
		// A concurrent create of the same request inserted the head first:
		// the next run takes the Dup path.
		if mongo.IsDuplicateKeyError(err) && try < sendTries {
			continue
		}
		return GroupResult{}, fmt.Errorf("msgstore: group: %w", err)
	}
}

// checkGroup validates r before the transaction. It returns the
// conversation ID and the uids without duplicates (and, for CREATE and ADD,
// without the actor).
func (s *Store) checkGroup(r GroupReq) (string, []string, error) {
	if err := session.ValidUID(r.Actor); err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	if len(r.UIDs) > s.cfg.MaxGroupUIDs {
		return "", nil, fmt.Errorf("%w: %d uids", ErrBadRequest, len(r.UIDs))
	}
	seen := map[string]bool{}
	var uids []string
	for _, u := range r.UIDs {
		if err := session.ValidUID(u); err != nil {
			return "", nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		if !seen[u] {
			seen[u] = true
			uids = append(uids, u)
		}
	}
	sort.Strings(uids)
	withoutActor := func() []string {
		out := uids[:0:0]
		for _, u := range uids {
			if u != r.Actor {
				out = append(out, u)
			}
		}
		return out
	}

	switch r.Op {
	case clientpb.GroupOp_GROUP_OP_CREATE:
		if r.Cmid == "" || len(r.Cmid) > s.cfg.MaxCmid {
			return "", nil, fmt.Errorf("%w: cmid of %d bytes", ErrBadRequest, len(r.Cmid))
		}
		conv, err := GroupConvFor(r.AppID, r.Actor, r.Cmid)
		if err != nil {
			return "", nil, err
		}
		uids = withoutActor()
		if 1+len(uids) > s.cfg.MaxGroupMembers {
			return "", nil, fmt.Errorf("%w: a group of %d members", ErrTooLarge, 1+len(uids))
		}
		return conv, uids, nil
	case clientpb.GroupOp_GROUP_OP_ADD:
		if len(uids) == 0 {
			return "", nil, fmt.Errorf("%w: an add of no uids", ErrBadRequest)
		}
		uids = withoutActor()
	case clientpb.GroupOp_GROUP_OP_LEAVE:
	case clientpb.GroupOp_GROUP_OP_REMOVE:
		if len(uids) != 1 || uids[0] == r.Actor {
			return "", nil, fmt.Errorf("%w: a remove of %v by %s", ErrBadRequest, r.UIDs, r.Actor)
		}
	default:
		return "", nil, fmt.Errorf("%w: group op %v", ErrBadRequest, r.Op)
	}
	c, err := ParseConv(r.Conv)
	if err != nil {
		return "", nil, err
	}
	if c.Type != TypeGroup {
		return "", nil, fmt.Errorf("%w: %s is not a group", ErrBadRequest, r.Conv)
	}
	if c.AppID != r.AppID {
		return "", nil, fmt.Errorf("%w: %s in %s", ErrNotMember, r.Actor, r.Conv)
	}
	return c.ID, uids, nil
}

func (s *Store) groupTxn(ctx context.Context, conv string, r GroupReq, uids []string) (GroupResult, error) {
	var h head
	err := s.msgs.FindOne(ctx, bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: 0}}).Decode(&h)
	found := err == nil
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return GroupResult{}, err
	}
	if r.Op == clientpb.GroupOp_GROUP_OP_CREATE {
		if found {
			return s.createDup(ctx, conv, r)
		}
		return s.createTxn(ctx, conv, r, uids)
	}

	_, member := h.Members[r.Actor]
	if !found || !member {
		if r.Op == clientpb.GroupOp_GROUP_OP_LEAVE {
			return GroupResult{Conv: conv}, nil
		}
		return GroupResult{}, fmt.Errorf("%w: %s in %s", ErrNotMember, r.Actor, conv)
	}

	seq := h.Next + 1
	set, unset := bson.D{}, bson.D{}
	ch := &clientpb.GroupChange{Op: r.Op, Actor: r.Actor}
	switch r.Op {
	case clientpb.GroupOp_GROUP_OP_ADD:
		for _, u := range uids {
			if _, ok := h.Members[u]; !ok {
				ch.Uids = append(ch.Uids, u)
				set = append(set, bson.E{Key: "members." + u, Value: seq})
				unset = append(unset, bson.E{Key: "former." + u, Value: ""})
			}
		}
		if len(ch.Uids) == 0 {
			return GroupResult{Conv: conv}, nil
		}
		if n := len(h.Members) + len(ch.Uids); n > s.cfg.MaxGroupMembers {
			return GroupResult{}, fmt.Errorf("%w: a group of %d members", ErrTooLarge, n)
		}
	case clientpb.GroupOp_GROUP_OP_LEAVE, clientpb.GroupOp_GROUP_OP_REMOVE:
		target := r.Actor
		if r.Op == clientpb.GroupOp_GROUP_OP_REMOVE {
			if h.Owner != r.Actor {
				return GroupResult{}, fmt.Errorf("%w: %s in %s", ErrNotGroupOwner, r.Actor, conv)
			}
			target = uids[0]
			if _, ok := h.Members[target]; !ok {
				return GroupResult{Conv: conv}, nil
			}
		}
		ch.Uids = []string{target}
		unset = append(unset, bson.E{Key: "members." + target, Value: ""})
		set = append(set, bson.E{Key: "former." + target, Value: Former{Join: h.Members[target], Left: seq}})
		if len(h.Former) > 0 && len(h.Former) >= s.cfg.MaxGroupFormer {
			unset = append(unset, bson.E{Key: "former." + oldestFormer(h.Former), Value: ""})
		}
		if target == h.Owner {
			delete(h.Members, target)
			ch.Owner = nextOwner(h.Members)
			set = append(set, bson.E{Key: "owner", Value: ch.Owner})
		}
	}

	update := bson.D{
		{Key: "$inc", Value: bson.D{{Key: "next", Value: 1}, {Key: "mver", Value: 1}}},
		{Key: "$max", Value: bson.D{{Key: "last_ts", Value: s.now().UnixMilli()}}},
		{Key: "$set", Value: set},
	}
	if len(unset) > 0 {
		update = append(update, bson.E{Key: "$unset", Value: unset})
	}
	opts := options.FindOneAndUpdate().
		SetReturnDocument(options.After).
		SetProjection(bson.D{{Key: "next", Value: 1}, {Key: "last_ts", Value: 1}, {Key: "mver", Value: 1}, {Key: "members", Value: 1}})
	var after head
	err = s.msgs.FindOneAndUpdate(ctx,
		bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: 0}, {Key: "mver", Value: h.MVer}},
		update, opts).Decode(&after)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return GroupResult{}, fmt.Errorf("the head of %s changed during the transaction", conv)
	}
	if err != nil {
		return GroupResult{}, err
	}
	if err := s.insertChange(ctx, conv, after.Next, after.LastTS, r, ch); err != nil {
		return GroupResult{}, err
	}
	return GroupResult{Conv: conv, Seq: after.Next, TS: after.LastTS, MVer: after.MVer,
		Members: memberList(after.Members), Change: ch}, nil
}

// createDup answers a CREATE whose group exists: the same request resent, or
// another request whose ID clashes.
func (s *Store) createDup(ctx context.Context, conv string, r GroupReq) (GroupResult, error) {
	var m Message
	err := s.msgs.FindOne(ctx, bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: 1}}).Decode(&m)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return GroupResult{}, err
	}
	if err != nil || m.Kind != KindSystem || m.From != r.Actor {
		return GroupResult{}, fmt.Errorf("%w: cmid clash on %s", ErrBadRequest, conv)
	}
	ch, err := DecodeChange(m.Body)
	if err != nil {
		return GroupResult{}, err
	}
	return GroupResult{Conv: conv, Seq: 1, TS: m.TS, Change: ch, Dup: true, Fanned: m.Fanned}, nil
}

func (s *Store) createTxn(ctx context.Context, conv string, r GroupReq, uids []string) (GroupResult, error) {
	h := head{Conv: conv, Next: 1, LastTS: s.now().UnixMilli(), Type: TypeGroup,
		Members: map[string]int64{r.Actor: 1}, Owner: r.Actor, MVer: 1}
	for _, u := range uids {
		h.Members[u] = 1
	}
	if _, err := s.msgs.InsertOne(ctx, h); err != nil {
		return GroupResult{}, err
	}
	ch := &clientpb.GroupChange{Op: r.Op, Actor: r.Actor, Uids: append([]string{r.Actor}, uids...), Owner: r.Actor}
	if err := s.insertChange(ctx, conv, 1, h.LastTS, r, ch); err != nil {
		return GroupResult{}, err
	}
	return GroupResult{Conv: conv, Seq: 1, TS: h.LastTS, MVer: 1, Members: memberList(h.Members), Change: ch}, nil
}

// insertChange inserts the system message that records ch.
func (s *Store) insertChange(ctx context.Context, conv string, seq, ts int64, r GroupReq, ch *clientpb.GroupChange) error {
	body, err := proto.Marshal(ch)
	if err != nil {
		return err
	}
	_, err = s.msgs.InsertOne(ctx, Message{
		Conv: conv, Seq: seq, From: r.Actor, FromDev: r.ActorDev, Kind: KindSystem,
		Body: body, TS: ts, Exp: time.UnixMilli(ts).Add(s.cfg.Retention),
	})
	return err
}

// DecodeChange decodes a system message body; an error is ErrBadRequest.
func DecodeChange(body []byte) (*clientpb.GroupChange, error) {
	ch := &clientpb.GroupChange{}
	if err := proto.Unmarshal(body, ch); err != nil {
		return nil, fmt.Errorf("%w: group change: %v", ErrBadRequest, err)
	}
	return ch, nil
}

// ChangeTargets returns uids ∪ ch.Uids (every op), sorted, each once: the
// fan-out and notify targets of ch's system message. A user the change
// names is a target even when it is no longer a member (a late Repair).
func ChangeTargets(uids []string, ch *clientpb.GroupChange) []string {
	seen := map[string]bool{}
	var out []string
	for _, u := range append(append([]string(nil), uids...), ch.GetUids()...) {
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	sort.Strings(out)
	return out
}

// FanOutChange is FanOut for a system message: one unordered bulk write
// over ChangeTargets(uids, ch). ch's CREATE/ADD uids get last and join =
// max(·, seq); its LEAVE/REMOVE uids get last and left = max(·, seq); the
// others last = max(last, seq).
func (s *Store) FanOutChange(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error {
	last := bson.E{Key: "last", Value: seq}
	others := entryUpdate(conv, bson.D{last})
	named := others
	switch ch.GetOp() {
	case clientpb.GroupOp_GROUP_OP_CREATE, clientpb.GroupOp_GROUP_OP_ADD:
		named = entryUpdate(conv, bson.D{last, {Key: "join", Value: seq}})
	case clientpb.GroupOp_GROUP_OP_LEAVE, clientpb.GroupOp_GROUP_OP_REMOVE:
		named = entryUpdate(conv, bson.D{last, {Key: "left", Value: seq}})
	}
	isNamed := map[string]bool{}
	for _, u := range ch.GetUids() {
		isNamed[u] = true
	}
	return s.fanOut(ctx, appid, ChangeTargets(uids, ch), func(u string) mongo.Pipeline {
		if isNamed[u] {
			return named
		}
		return others
	})
}

// nextOwner is the member with the lowest join, ties the lowest uid; "" when
// there is none.
func nextOwner(members map[string]int64) string {
	owner := ""
	for u, join := range members {
		if owner == "" || join < members[owner] || join == members[owner] && u < owner {
			owner = u
		}
	}
	return owner
}

// oldestFormer is the former entry with the lowest left, ties the lowest uid.
func oldestFormer(former map[string]Former) string {
	oldest := ""
	for u, f := range former {
		if oldest == "" || f.Left < former[oldest].Left || f.Left == former[oldest].Left && u < oldest {
			oldest = u
		}
	}
	return oldest
}

func memberList(members map[string]int64) []string {
	out := make([]string, 0, len(members))
	for u := range members {
		out = append(out, u)
	}
	sort.Strings(out)
	return out
}
