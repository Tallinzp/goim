package msgstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Tallinzp/goim/api/clientpb"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func fanOut(t testing.TB, s *Store, appid, conv string, seq int64, uids ...string) {
	t.Helper()
	if err := s.FanOut(context.Background(), appid, conv, seq, uids); err != nil {
		t.Fatalf("FanOut(%s, %d, %v): %v", conv, seq, uids, err)
	}
}

func syncOf(t testing.TB, s *Store, appid, u string, ver int64) SyncResult {
	t.Helper()
	r, err := s.Sync(context.Background(), SyncReq{AppID: appid, UID: u, Ver: ver})
	if err != nil {
		t.Fatalf("Sync(%s, %d): %v", u, ver, err)
	}
	return r
}

// entryOf returns u's entry of conv and the document's ver, by a full sync.
func entryOf(t testing.TB, s *Store, appid, u, conv string) (Entry, int64) {
	t.Helper()
	r := syncOf(t, s, appid, u, 0)
	for _, e := range r.Entries {
		if e.Conv == conv {
			return e, r.Ver
		}
	}
	t.Fatalf("no entry %s for %s (got %+v)", conv, u, r.Entries)
	return Entry{}, 0
}

func TestFanOutCreatesAndKeepsTheMax(t *testing.T) {
	s := newStore(t)
	conv, a, b := single(t)
	fanOut(t, s, "app", conv, 3, a, b)
	for _, u := range []string{a, b} {
		e, ver := entryOf(t, s, "app", u, conv)
		if ver != 1 || e.Last != 3 || e.V != 1 || e.Read != 0 {
			t.Errorf("%s: entry %+v ver %d, want Last 3 V 1 ver 1", u, e, ver)
		}
	}
	fanOut(t, s, "app", conv, 2, a)
	e, ver := entryOf(t, s, "app", a, conv)
	if ver != 2 || e.Last != 3 || e.V != 2 {
		t.Errorf("after a lower seq: entry %+v ver %d, want Last 3 V 2 ver 2", e, ver)
	}
	if err := s.FanOut(context.Background(), "app", conv, 4, nil); err != nil {
		t.Errorf("FanOut with no uids: %v", err)
	}
}

// Review Focus 1: an appid with dots stays one field name.
func TestFanOutAppIDWithDots(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	conv, err := SingleConv("com.example.chat", a, b)
	if err != nil {
		t.Fatal(err)
	}
	fanOut(t, s, "com.example.chat", conv, 1, a)
	var doc struct {
		Convs bson.M `bson:"convs"`
	}
	if err := s.uconv.FindOne(context.Background(), bson.D{{Key: "_id", Value: UconvID("com.example.chat", a)}}).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc.Convs[conv]; !ok || len(doc.Convs) != 1 {
		t.Fatalf("convs = %v, want the one key %q", doc.Convs, conv)
	}
	r := syncOf(t, s, "com.example.chat", a, 0)
	if len(r.Entries) != 1 || r.Entries[0].Conv != conv || r.Entries[0].Last != 1 {
		t.Fatalf("Sync = %+v, want one entry %s", r.Entries, conv)
	}
}

func TestMarkRead(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv, a, _ := single(t)
	fanOut(t, s, "app", conv, 5, a)
	mark := func(r ReadReq) error {
		if r.AppID == "" {
			r.AppID = "app"
		}
		return s.MarkRead(ctx, r)
	}
	if err := mark(ReadReq{UID: a, Conv: conv, Seq: 3}); err != nil {
		t.Fatal(err)
	}
	e, ver := entryOf(t, s, "app", a, conv)
	if e.Read != 3 || e.Last != 5 || ver != 2 || e.V != 2 {
		t.Errorf("after read 3: %+v ver %d", e, ver)
	}
	if err := mark(ReadReq{UID: a, Conv: conv, Seq: 2}); err != nil {
		t.Fatal(err)
	}
	e, ver = entryOf(t, s, "app", a, conv)
	if e.Read != 3 || ver != 3 || e.V != 3 {
		t.Errorf("after read 2: %+v ver %d, want Read 3 ver 3", e, ver)
	}
	if err := mark(ReadReq{UID: a, Conv: conv, Seq: 0}); !errors.Is(err, ErrBadRequest) {
		t.Errorf("seq 0: %v, want ErrBadRequest", err)
	}
	if err := mark(ReadReq{UID: uid(), Conv: conv, Seq: 1}); !errors.Is(err, ErrNotMember) {
		t.Errorf("third uid: %v, want ErrNotMember", err)
	}
	if err := mark(ReadReq{AppID: "app2", UID: a, Conv: conv, Seq: 1}); !errors.Is(err, ErrNotMember) {
		t.Errorf("other appid: %v, want ErrNotMember", err)
	}
	g := group(t)
	m := uid()
	putGroupHead(t, s, g, map[string]int64{m: 1})
	if err := mark(ReadReq{UID: m, Conv: g, Seq: 1}); err != nil {
		t.Errorf("group member: %v", err)
	}
	if err := mark(ReadReq{UID: uid(), Conv: g, Seq: 1}); !errors.Is(err, ErrNotMember) {
		t.Errorf("group non-member: %v, want ErrNotMember", err)
	}
	if err := mark(ReadReq{UID: m, Conv: group(t), Seq: 1}); !errors.Is(err, ErrNotMember) {
		t.Errorf("group without a head: %v, want ErrNotMember", err)
	}
}

// Review Focus 2: a read before the fan-out is kept.
func TestMarkReadBeforeFanOut(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	if err := s.MarkRead(context.Background(), ReadReq{AppID: "app", UID: a, Conv: conv, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if e, _ := entryOf(t, s, "app", a, conv); e.Read != 1 || e.Last != 0 {
		t.Errorf("after read: %+v, want Read 1 Last 0", e)
	}
	fanOut(t, s, "app", conv, 1, a)
	if e, _ := entryOf(t, s, "app", a, conv); e.Read != 1 || e.Last != 1 {
		t.Errorf("after fan-out: %+v, want Read 1 Last 1", e)
	}
}

func TestSyncDelta(t *testing.T) {
	s := newStore(t)
	u := uid()
	var convs []string
	for i := 0; i < 3; i++ {
		c, err := SingleConv("app", u, uid())
		if err != nil {
			t.Fatal(err)
		}
		convs = append(convs, c)
		fanOut(t, s, "app", c, 1, u)
	}
	r := syncOf(t, s, "app", u, 1)
	if len(r.Entries) != 2 || r.Entries[0].Conv != convs[1] || r.Entries[1].Conv != convs[2] ||
		r.Entries[0].V != 2 || r.Entries[1].V != 3 || r.More || r.Ver != 3 {
		t.Fatalf("Sync(1) = %+v", r)
	}
	if r := syncOf(t, s, "app", u, 3); len(r.Entries) != 0 || r.Ver != 3 || r.More {
		t.Fatalf("Sync(3) = %+v", r)
	}
	if r := syncOf(t, s, "app", uid(), 0); len(r.Entries) != 0 || r.Ver != 0 {
		t.Fatalf("Sync of no document = %+v", r)
	}
}

func TestSyncPagesSeeChangesBetweenPages(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxSyncEntries = 2
	s := newStoreWith(t, cfg)
	u := uid()
	var convs []string
	for i := 0; i < 5; i++ {
		c, _ := SingleConv("app", u, uid())
		convs = append(convs, c)
		fanOut(t, s, "app", c, 1, u)
	}
	r := syncOf(t, s, "app", u, 0)
	if len(r.Entries) != 2 || !r.More {
		t.Fatalf("page 1 = %+v, want 2 entries and More", r)
	}
	fanOut(t, s, "app", convs[0], 2, u)
	seen := map[string]Entry{}
	for _, e := range r.Entries {
		seen[e.Conv] = e
	}
	for pages := 1; r.More; pages++ {
		if pages > 5 {
			t.Fatal("too many pages")
		}
		r = syncOf(t, s, "app", u, r.Entries[len(r.Entries)-1].V)
		for _, e := range r.Entries {
			seen[e.Conv] = e
		}
	}
	for _, c := range convs {
		if _, ok := seen[c]; !ok {
			t.Errorf("conv %s missing from the pages", c)
		}
	}
	if e := seen[convs[0]]; e.Last != 2 || e.V != 6 {
		t.Errorf("first conv = %+v, want Last 2 V 6 in a later page", e)
	}
}

func TestSyncByteCap(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxSyncBytes = 300
	s := newStoreWith(t, cfg)
	u := "u" + strings.Repeat("a", 30)
	for i := 0; i < 4; i++ {
		c, _ := SingleConv("app", u, "u"+strings.Repeat("b", 30)+uid())
		fanOut(t, s, "app", c, 1, u)
	}
	r := syncOf(t, s, "app", u, 0)
	if len(r.Entries) != 2 || !r.More {
		t.Fatalf("cap 300: %d entries More %v, want 2 and More", len(r.Entries), r.More)
	}
	cfg.MaxSyncBytes = 10
	s.cfg = cfg
	r = syncOf(t, s, "app", u, 0)
	if len(r.Entries) != 1 || !r.More {
		t.Fatalf("cap 10: %d entries More %v, want 1 and More", len(r.Entries), r.More)
	}
}

func TestAppIDsNeverMix(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	fanOut(t, s, "app", conv, 1, a)
	if r := syncOf(t, s, "app2", a, 0); len(r.Entries) != 0 || r.Ver != 0 {
		t.Fatalf("Sync in app2 = %+v, want nothing", r)
	}
}

func TestEntryActive(t *testing.T) {
	for _, c := range []struct {
		e    Entry
		want bool
	}{{Entry{}, true}, {Entry{Join: 1}, true}, {Entry{Join: 1, Left: 3}, false}, {Entry{Join: 5, Left: 3}, true}} {
		if c.e.Active() != c.want {
			t.Errorf("%+v.Active() = %v", c.e, !c.want)
		}
	}
}

// Review O7: a former member's READ is NOT_MEMBER, by design.
func TestFormerMemberCannotMarkRead(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{b}})
	if err := s.MarkRead(context.Background(), ReadReq{AppID: "app", UID: b, Conv: g, Seq: 1}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("MarkRead by a former member: %v, want ErrNotMember", err)
	}
}
