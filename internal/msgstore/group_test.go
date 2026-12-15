package msgstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/proto"
)

// grp runs one membership change of appid "app" and fails t on an error.
func grp(t testing.TB, s *Store, r GroupReq) GroupResult {
	t.Helper()
	r.AppID = "app"
	if r.ActorDev == "" {
		r.ActorDev = "d-" + r.Actor
	}
	res, err := s.Group(context.Background(), r)
	if err != nil {
		t.Fatalf("Group(%+v): %v", r, err)
	}
	return res
}

// create makes a group of actor and uids with a fresh cmid.
func create(t testing.TB, s *Store, actor string, uids ...string) GroupResult {
	t.Helper()
	return grp(t, s, GroupReq{Actor: actor, Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: uids, Cmid: uid()})
}

// getMsg reads conv's message at seq.
func getMsg(t testing.TB, s *Store, conv string, seq int64) Message {
	t.Helper()
	var m Message
	if err := s.msgs.FindOne(context.Background(), bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: seq}}).Decode(&m); err != nil {
		t.Fatalf("message %s/%d: %v", conv, seq, err)
	}
	return m
}

func sorted(uids ...string) []string {
	out := append([]string(nil), uids...)
	sort.Strings(out)
	return out
}

func change(op clientpb.GroupOp, actor string, uids []string, owner string) *clientpb.GroupChange {
	return &clientpb.GroupChange{Op: op, Actor: actor, Uids: uids, Owner: owner}
}

func wantChange(t testing.TB, got, want *clientpb.GroupChange) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Fatalf("change = %v, want %v", got, want)
	}
}

func TestGroupDefaults(t *testing.T) {
	c := DefaultConfig()
	if c.MaxGroupMembers != 500 || c.MaxGroupUIDs != 100 || c.MaxGroupFormer != 500 {
		t.Fatalf("group limits = %d %d %d, want 500 100 500", c.MaxGroupMembers, c.MaxGroupUIDs, c.MaxGroupFormer)
	}
}

func TestGroupCreate(t *testing.T) {
	s := newStore(t)
	a, b, c := uid(), uid(), uid()
	r := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{b, c, b, a}, Cmid: "k1"})
	want, _ := GroupConvFor("app", a, "k1")
	pc, err := ParseConv(r.Conv)
	if r.Conv != want || err != nil || pc.Type != TypeGroup {
		t.Fatalf("Conv = %q (%v), want %q", r.Conv, err, want)
	}
	if r.Seq != 1 || r.MVer != 1 || r.Dup || r.Fanned || fmt.Sprint(r.Members) != fmt.Sprint(sorted(a, b, c)) {
		t.Fatalf("result = %+v", r)
	}
	h, ok := getHead(t, s, r.Conv)
	if !ok || h.Next != 1 || h.Type != TypeGroup || h.Owner != a || h.MVer != 1 || len(h.Members) != 3 ||
		h.Members[a] != 1 || h.Members[b] != 1 || h.Members[c] != 1 || len(h.Former) != 0 {
		t.Fatalf("head = %+v (found %v)", h, ok)
	}
	m := getMsg(t, s, r.Conv, 1)
	if m.Kind != KindSystem || m.From != a || m.FromDev != "d-"+a || m.Cmid != "" || m.Fanned || m.TS != h.LastTS || m.TS != r.TS {
		t.Fatalf("message = %+v, head last_ts %d", m, h.LastTS)
	}
	if want := time.UnixMilli(m.TS).Add(s.cfg.Retention); !m.Exp.Equal(want) {
		t.Fatalf("exp = %v, want %v", m.Exp, want)
	}
	ch, err := DecodeChange(m.Body)
	if err != nil {
		t.Fatal(err)
	}
	wantCh := change(clientpb.GroupOp_GROUP_OP_CREATE, a, append([]string{a}, sorted(b, c)...), a)
	wantChange(t, ch, wantCh)
	wantChange(t, r.Change, wantCh)

	alone := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_CREATE, Cmid: "k2"})
	h, ok = getHead(t, s, alone.Conv)
	if !ok || len(h.Members) != 1 || h.Members[a] != 1 {
		t.Fatalf("alone head = %+v (found %v)", h, ok)
	}
}

func TestGroupCreateIsIdempotent(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	req := GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{b}, Cmid: "k1"}
	first := grp(t, s, req)
	again := grp(t, s, req)
	if !again.Dup || again.Conv != first.Conv || again.Seq != 1 || again.TS != first.TS || again.Members != nil ||
		again.MVer != 0 || again.Fanned {
		t.Fatalf("resend = %+v, first %+v", again, first)
	}
	wantChange(t, again.Change, first.Change)
	if n := countMsgs(t, s, first.Conv, nil); n != 2 {
		t.Fatalf("%d documents, want 2 (head + seq 1)", n)
	}
	other := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{b}, Cmid: "k3"})
	byB := grp(t, s, GroupReq{Actor: b, Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{a}, Cmid: "k1"})
	if other.Conv == first.Conv || byB.Conv == first.Conv || other.Dup || byB.Dup {
		t.Fatalf("other cmid %+v, other creator %+v, first %s", other, byB, first.Conv)
	}
}

func TestConcurrentGroupCreatesMakeOneGroup(t *testing.T) {
	s, log := newCountingStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a, b := uid(), uid()
	for round := 0; round < 10; round++ {
		req := GroupReq{AppID: "app", Actor: a, ActorDev: "d", Op: clientpb.GroupOp_GROUP_OP_CREATE, UIDs: []string{b}, Cmid: uid()}
		var res [2]GroupResult
		var errs [2]error
		var wg sync.WaitGroup
		for i := range res {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res[i], errs[i] = s.Group(ctx, req)
			}()
		}
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("round %d: errors %v, %v", round, errs[0], errs[1])
		}
		if res[0].Conv != res[1].Conv || res[0].Seq != 1 || res[1].Seq != 1 || res[0].Dup == res[1].Dup {
			t.Fatalf("round %d: results %+v and %+v", round, res[0], res[1])
		}
		if n := countMsgs(t, s, res[0].Conv, nil); n != 2 {
			t.Fatalf("round %d: %d documents, want 2", round, n)
		}
	}
	t.Logf("retries: %v", log.counts())
	log.checkKeys(t)
}

func TestGroupRejectsBadRequests(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	conv, x, _ := single(t)
	many := make([]string, 101)
	for i := range many {
		many[i] = uid()
	}
	other, _ := GroupConvFor("app2", a, "k")
	noHead, _ := GroupConvFor("app", a, "never")
	const (
		opCreate = clientpb.GroupOp_GROUP_OP_CREATE
		opAdd    = clientpb.GroupOp_GROUP_OP_ADD
		opRemove = clientpb.GroupOp_GROUP_OP_REMOVE
	)
	for name, c := range map[string]struct {
		r    GroupReq
		want error
	}{
		"create 101 uids":        {GroupReq{Actor: a, Op: opCreate, UIDs: many, Cmid: "k"}, ErrBadRequest},
		"create bad uid":         {GroupReq{Actor: a, Op: opCreate, UIDs: []string{"a:b"}, Cmid: "k"}, ErrBadRequest},
		"create empty cmid":      {GroupReq{Actor: a, Op: opCreate, UIDs: []string{b}}, ErrBadRequest},
		"create 65-byte cmid":    {GroupReq{Actor: a, Op: opCreate, UIDs: []string{b}, Cmid: strings.Repeat("k", 65)}, ErrBadRequest},
		"bad actor":              {GroupReq{Actor: "a b", Op: opCreate, Cmid: "k"}, ErrBadRequest},
		"no op":                  {GroupReq{Actor: a, Conv: g}, ErrBadRequest},
		"add no uids":            {GroupReq{Actor: a, Op: opAdd, Conv: g}, ErrBadRequest},
		"add to one-to-one":      {GroupReq{Actor: x, Op: opAdd, Conv: conv, UIDs: []string{b}}, ErrBadRequest},
		"remove no uid":          {GroupReq{Actor: a, Op: opRemove, Conv: g}, ErrBadRequest},
		"remove two uids":        {GroupReq{Actor: a, Op: opRemove, Conv: g, UIDs: []string{b, uid()}}, ErrBadRequest},
		"remove the actor":       {GroupReq{Actor: a, Op: opRemove, Conv: g, UIDs: []string{a}}, ErrBadRequest},
		"add to another appid":   {GroupReq{Actor: a, Op: opAdd, Conv: other, UIDs: []string{b}}, ErrNotMember},
		"add to a group no head": {GroupReq{Actor: a, Op: opAdd, Conv: noHead, UIDs: []string{b}}, ErrNotMember},
	} {
		c.r.AppID = "app"
		if _, err := s.Group(context.Background(), c.r); !errors.Is(err, c.want) {
			t.Errorf("%s: error = %v, want %v", name, err, c.want)
		}
	}
	if h, _ := getHead(t, s, g); h.Next != 1 || h.MVer != 1 {
		t.Fatalf("head changed: %+v", h)
	}
}

func TestGroupAddSkipsMembers(t *testing.T) {
	s := newStore(t)
	a, b, c, d := uid(), uid(), uid(), uid()
	g := create(t, s, a, b, c).Conv
	send(t, s, g, a, []byte("2"))
	send(t, s, g, a, []byte("3"))
	add := clientpb.GroupOp_GROUP_OP_ADD
	r := grp(t, s, GroupReq{Actor: b, Op: add, Conv: g, UIDs: []string{d, c, d, b}})
	if r.Conv != g || r.Seq != 4 || r.MVer != 2 || fmt.Sprint(r.Members) != fmt.Sprint(sorted(a, b, c, d)) {
		t.Fatalf("add = %+v", r)
	}
	wantChange(t, r.Change, change(add, b, []string{d}, ""))
	if h, _ := getHead(t, s, g); h.Members[d] != 4 || h.Members[c] != 1 || h.Owner != a {
		t.Fatalf("head = %+v", h)
	}
	if ch, err := DecodeChange(getMsg(t, s, g, 4).Body); err != nil || !proto.Equal(ch, r.Change) {
		t.Fatalf("seq 4 change = %v (%v)", ch, err)
	}

	r = grp(t, s, GroupReq{Actor: a, Op: add, Conv: g, UIDs: []string{c, d}})
	if r.Conv != g || r.Seq != 0 || r.Change != nil || r.Members != nil || r.MVer != 0 {
		t.Fatalf("add of members = %+v", r)
	}
	if h, _ := getHead(t, s, g); h.Next != 4 || h.MVer != 2 {
		t.Fatalf("head after no-op add = %+v", h)
	}
	if n := countMsgs(t, s, g, bson.D{{Key: "seq", Value: 5}}); n != 0 {
		t.Fatal("a message at seq 5")
	}
	if _, err := s.Group(context.Background(), GroupReq{AppID: "app", Actor: uid(), Op: add, Conv: g, UIDs: []string{uid()}}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("add by a non-member: %v, want ErrNotMember", err)
	}
}

func TestGroupMemberLimit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxGroupMembers = 4
	s := newStoreWith(t, cfg)
	a := uid()
	g := create(t, s, a, uid(), uid()).Conv
	add := clientpb.GroupOp_GROUP_OP_ADD
	grp(t, s, GroupReq{Actor: a, Op: add, Conv: g, UIDs: []string{uid()}})
	if _, err := s.Group(context.Background(), GroupReq{AppID: "app", Actor: a, Op: add, Conv: g, UIDs: []string{uid()}}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("fifth member: %v, want ErrTooLarge", err)
	}
	if h, _ := getHead(t, s, g); len(h.Members) != 4 || h.Next != 2 || h.MVer != 2 {
		t.Fatalf("head = %+v", h)
	}
	x := uid()
	_, err := s.Group(context.Background(), GroupReq{AppID: "app", Actor: x, Op: clientpb.GroupOp_GROUP_OP_CREATE,
		UIDs: []string{uid(), uid(), uid(), uid()}, Cmid: "big"})
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("create of 5: %v, want ErrTooLarge", err)
	}
	big, _ := GroupConvFor("app", x, "big")
	if _, ok := getHead(t, s, big); ok {
		t.Fatal("a head for the refused create")
	}
}

func TestGroupLeaveHandsOverTheOwner(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	a, b, c := uid(), uid(), uid()
	d := "u-" + uid()[1:] // sorts below b and c: only its later join keeps it from the owner
	g := create(t, s, a, b, c).Conv
	const (
		add    = clientpb.GroupOp_GROUP_OP_ADD
		leave  = clientpb.GroupOp_GROUP_OP_LEAVE
		remove = clientpb.GroupOp_GROUP_OP_REMOVE
	)
	grp(t, s, GroupReq{Actor: a, Op: add, Conv: g, UIDs: []string{d}})
	o, p := b, c
	if c < b {
		o, p = c, b
	}

	r := grp(t, s, GroupReq{Actor: a, Op: leave, Conv: g})
	if r.Seq != 3 || r.MVer != 3 || fmt.Sprint(r.Members) != fmt.Sprint(sorted(b, c, d)) {
		t.Fatalf("leave by a = %+v", r)
	}
	wantChange(t, r.Change, change(leave, a, []string{a}, o))
	h, _ := getHead(t, s, g)
	if h.Owner != o || len(h.Members) != 3 || h.Members[b] != 1 || h.Members[c] != 1 || h.Members[d] != 2 {
		t.Fatalf("head = %+v", h)
	}
	if _, err := s.Group(ctx, GroupReq{AppID: "app", Actor: a, Op: remove, Conv: g, UIDs: []string{d}}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("remove by a former member: %v, want ErrNotMember", err)
	}
	if _, err := s.Group(ctx, GroupReq{AppID: "app", Actor: d, Op: remove, Conv: g, UIDs: []string{b}}); !errors.Is(err, ErrNotGroupOwner) {
		t.Fatalf("remove by d: %v, want ErrNotGroupOwner", err)
	}

	r = grp(t, s, GroupReq{Actor: d, Op: leave, Conv: g})
	if r.Seq != 4 {
		t.Fatalf("leave by d = %+v", r)
	}
	wantChange(t, r.Change, change(leave, d, []string{d}, ""))
	if h, _ := getHead(t, s, g); h.Owner != o {
		t.Fatalf("owner = %q, want %q", h.Owner, o)
	}
	if r := grp(t, s, GroupReq{Actor: a, Op: leave, Conv: g}); r.Seq != 0 || r.Conv != g || r.Change != nil {
		t.Fatalf("second leave by a = %+v", r)
	}

	r = grp(t, s, GroupReq{Actor: o, Op: leave, Conv: g})
	wantChange(t, r.Change, change(leave, o, []string{o}, p))
	r = grp(t, s, GroupReq{Actor: p, Op: leave, Conv: g})
	if r.Seq != 6 || len(r.Members) != 0 {
		t.Fatalf("last leave = %+v", r)
	}
	h, _ = getHead(t, s, g)
	if h.Owner != "" || len(h.Members) != 0 {
		t.Fatalf("head after the last leave = %+v", h)
	}
	if _, err := s.Group(ctx, GroupReq{AppID: "app", Actor: o, Op: add, Conv: g, UIDs: []string{a}}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("add by o: %v, want ErrNotMember", err)
	}
	if _, err := s.Send(ctx, SendReq{AppID: "app", From: o, Conv: g, Cmid: "x", Body: []byte("x")}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("send by o: %v, want ErrNotMember", err)
	}
	want := map[string]Former{a: {1, 3}, d: {2, 4}, o: {1, 5}, p: {1, 6}}
	if fmt.Sprint(h.Former) != fmt.Sprint(want) {
		t.Fatalf("former = %v, want %v", h.Former, want)
	}
}

func TestGroupRemove(t *testing.T) {
	s := newStore(t)
	a, b, c := uid(), uid(), uid()
	g := create(t, s, a, b, c).Conv
	remove := clientpb.GroupOp_GROUP_OP_REMOVE
	r := grp(t, s, GroupReq{Actor: a, Op: remove, Conv: g, UIDs: []string{b}})
	if r.Seq != 2 || fmt.Sprint(r.Members) != fmt.Sprint(sorted(a, c)) {
		t.Fatalf("remove = %+v", r)
	}
	wantChange(t, r.Change, change(remove, a, []string{b}, ""))
	h, _ := getHead(t, s, g)
	if h.Owner != a || len(h.Members) != 2 || h.Members[a] != 1 || h.Members[c] != 1 || h.Former[b] != (Former{1, 2}) {
		t.Fatalf("head = %+v", h)
	}
	if r := grp(t, s, GroupReq{Actor: a, Op: remove, Conv: g, UIDs: []string{b}}); r.Seq != 0 || r.Conv != g {
		t.Fatalf("second remove = %+v", r)
	}
	if _, err := s.Send(context.Background(), SendReq{AppID: "app", From: b, Conv: g, Cmid: "x", Body: []byte("x")}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("send by b: %v, want ErrNotMember", err)
	}
	if r := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: g, UIDs: []string{b}}); r.Seq != 3 {
		t.Fatalf("add back = %+v", r)
	}
	h, _ = getHead(t, s, g)
	if _, ok := h.Former[b]; ok || h.Members[b] != 3 {
		t.Fatalf("head after the add = %+v", h)
	}
}

func TestGroupFormerIsCapped(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxGroupFormer = 2
	s := newStoreWith(t, cfg)
	a, b, c, d := uid(), uid(), uid(), uid()
	g := create(t, s, a, b, c, d).Conv
	for _, u := range []string{b, c, d} {
		grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{u}})
	}
	h, _ := getHead(t, s, g)
	want := map[string]Former{c: {1, 3}, d: {1, 4}}
	if fmt.Sprint(h.Former) != fmt.Sprint(want) {
		t.Fatalf("former = %v, want %v", h.Former, want)
	}
}

func TestGroupLeaveWithFormerCapZero(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxGroupFormer = 0
	s := newStoreWith(t, cfg)
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	r := grp(t, s, GroupReq{Actor: b, Op: clientpb.GroupOp_GROUP_OP_LEAVE, Conv: g})
	if r.Seq != 2 {
		t.Fatalf("leave = %+v, want seq 2", r)
	}
	if h, _ := getHead(t, s, g); len(h.Members) != 1 || len(h.Former) != 1 {
		t.Fatalf("head = %+v", h)
	}
}

// Sends and adds race on one head; WithTransaction retries the losers.
// Kept small (3 senders of 10, 5 adds) to run well under -race on 2 cores.
func TestGroupChangesAndSendsKeepSeqsConsecutive(t *testing.T) {
	s := newStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	const senders, sends, adds = 3, 10, 5
	added := make([]string, adds)
	for i := range added {
		added[i] = uid()
	}
	errs := make(chan error, senders*sends+adds)
	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		from := a
		if i == senders-1 {
			from = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < sends; j++ {
				_, err := s.Send(ctx, SendReq{AppID: "app", From: from, FromDev: "d", Conv: g, Cmid: uid(), Body: []byte("x")})
				errs <- err
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, u := range added {
			_, err := s.Group(ctx, GroupReq{AppID: "app", Actor: a, Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: g, UIDs: []string{u}})
			errs <- err
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	h, _ := getHead(t, s, g)
	if want := int64(1 + senders*sends + adds); h.Next != want {
		t.Fatalf("next = %d, want %d", h.Next, want)
	}
	for seq := int64(1); seq <= h.Next; seq++ {
		if n := countMsgs(t, s, g, bson.D{{Key: "seq", Value: seq}}); n != 1 {
			t.Fatalf("seq %d: %d messages", seq, n)
		}
	}
	cur, err := s.msgs.Find(ctx, bson.D{{Key: "conv", Value: g}, {Key: "kind", Value: KindSystem}, {Key: "seq", Value: bson.D{{Key: "$gt", Value: 1}}}})
	if err != nil {
		t.Fatal(err)
	}
	var msgs []Message
	if err := cur.All(ctx, &msgs); err != nil {
		t.Fatal(err)
	}
	if len(msgs) != adds {
		t.Fatalf("%d add messages, want %d", len(msgs), adds)
	}
	for _, m := range msgs {
		ch, err := DecodeChange(m.Body)
		if err != nil || len(ch.Uids) != 1 || h.Members[ch.Uids[0]] != m.Seq {
			t.Fatalf("seq %d: change %v (%v), members %v", m.Seq, ch, err, h.Members)
		}
	}
}

// entry returns u's entry of conv in appid "app", by a full sync; ok is
// false when there is none.
func entry(t testing.TB, s *Store, u, conv string) (Entry, bool) {
	t.Helper()
	for _, e := range syncOf(t, s, "app", u, 0).Entries {
		if e.Conv == conv {
			return e, true
		}
	}
	return Entry{}, false
}

func fanOutChange(t testing.TB, s *Store, conv string, seq int64, uids []string, ch *clientpb.GroupChange) {
	t.Helper()
	if err := s.FanOutChange(context.Background(), "app", conv, seq, uids, ch); err != nil {
		t.Fatalf("FanOutChange(%s, %d, %v, %v): %v", conv, seq, uids, ch, err)
	}
}

// wantEntry checks u's entry of conv: last, join, left and Active.
func wantEntry(t testing.TB, s *Store, u, conv string, last, join, left int64, active bool) Entry {
	t.Helper()
	e, ok := entry(t, s, u, conv)
	if !ok || e.Last != last || e.Join != join || e.Left != left || e.Active() != active {
		t.Fatalf("%s's entry = %+v (found %v, active %v), want last %d join %d left %d active %v",
			u, e, ok, e.Active(), last, join, left, active)
	}
	return e
}

func TestFanOutChangeSetsJoinAndLeft(t *testing.T) {
	s := newStore(t)
	conv := group(t)
	a, b, d := uid(), uid(), uid()
	add, remove := clientpb.GroupOp_GROUP_OP_ADD, clientpb.GroupOp_GROUP_OP_REMOVE
	fanOutChange(t, s, conv, 4, []string{a, b}, change(add, a, []string{d}, ""))
	wantEntry(t, s, d, conv, 4, 4, 0, true)
	wantEntry(t, s, a, conv, 4, 0, 0, true)
	wantEntry(t, s, b, conv, 4, 0, 0, true)

	rm := change(remove, a, []string{b}, "")
	fanOutChange(t, s, conv, 6, []string{a, d}, rm)
	first := wantEntry(t, s, b, conv, 6, 0, 6, false)
	wantEntry(t, s, a, conv, 6, 0, 0, true)
	wantEntry(t, s, d, conv, 6, 4, 0, true)
	if got := ChangeTargets([]string{a, d}, rm); fmt.Sprint(got) != fmt.Sprint(sorted(a, b, d)) {
		t.Fatalf("ChangeTargets = %v, want %v", got, sorted(a, b, d))
	}

	fanOutChange(t, s, conv, 6, []string{a, d}, rm)
	again := wantEntry(t, s, b, conv, 6, 0, 6, false)
	if again.Read != first.Read || again.V <= first.V {
		t.Fatalf("after a repeat: %+v, before %+v; want only V to grow", again, first)
	}
}

// Review O1: a Repair of an add that runs after the user left still sets join.
func TestLateAddFanOutStillSetsJoin(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	a, b, d := uid(), uid(), uid()
	g := create(t, s, a, b).Conv
	added := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: g, UIDs: []string{d}})
	removed := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{d}})
	if added.Seq != 2 || removed.Seq != 3 {
		t.Fatalf("seqs %d %d, want 2 3", added.Seq, removed.Seq)
	}
	fanOutChange(t, s, g, removed.Seq, removed.Members, removed.Change)

	uids, _, err := s.Members(ctx, g, added.Seq)
	if err != nil {
		t.Fatal(err)
	}
	fanOutChange(t, s, g, added.Seq, uids, added.Change)
	wantEntry(t, s, d, g, 3, 2, 3, false)
}

// Spec, Verification: a stale fan-out does not show a removed member the
// group again.
func TestStaleFanOutKeepsARemovedMemberHidden(t *testing.T) {
	ctx := context.Background()
	for _, staleFirst := range []bool{false, true} {
		s := newStore(t)
		a, b := uid(), uid()
		created := create(t, s, a, b)
		g := created.Conv
		fanOutChange(t, s, g, 1, created.Members, created.Change)
		sent := send(t, s, g, a, []byte("x"))
		stale := func() {
			if err := s.FanOut(ctx, "app", g, sent.Seq, sorted(a, b)); err != nil {
				t.Fatal(err)
			}
		}
		if staleFirst {
			stale()
		}
		removed := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{b}})
		if sent.Seq != 2 || removed.Seq != 3 {
			t.Fatalf("seqs %d %d, want 2 3", sent.Seq, removed.Seq)
		}
		fanOutChange(t, s, g, removed.Seq, removed.Members, removed.Change)
		if !staleFirst {
			stale()
		}
		wantEntry(t, s, b, g, 3, 1, 3, false)
	}
}
