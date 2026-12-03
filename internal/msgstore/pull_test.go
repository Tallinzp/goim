package msgstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func pull(t testing.TB, s *Store, r PullReq) PullResult {
	t.Helper()
	if r.AppID == "" {
		r.AppID = "app"
	}
	res, err := s.Pull(context.Background(), r)
	if err != nil {
		t.Fatalf("Pull(%+v): %v", r, err)
	}
	return res
}

func seqsOf(ms []Message) []int64 {
	out := make([]int64, len(ms))
	for i, m := range ms {
		out[i] = m.Seq
	}
	return out
}

func wantSeqs(t testing.TB, got []Message, want ...int64) {
	t.Helper()
	if fmt.Sprint(seqsOf(got)) != fmt.Sprint(want) {
		t.Fatalf("seqs = %v, want %v", seqsOf(got), want)
	}
}

func TestPullReturnsMessagesAfterSeq(t *testing.T) {
	s := newStore(t)
	conv, a, b := single(t)
	sent := map[int64]SendResult{}
	for i := 1; i <= 5; i++ {
		sent[int64(i)] = send(t, s, conv, a, []byte(fmt.Sprintf("body %d", i)))
	}
	r := pull(t, s, PullReq{UID: b, Conv: conv, AfterSeq: 2})
	wantSeqs(t, r.Msgs, 3, 4, 5)
	if r.More {
		t.Error("More = true, want false")
	}
	for _, m := range r.Msgs {
		if m.From != a || m.FromDev != "d-"+a || m.Cmid == "" || string(m.Body) != fmt.Sprintf("body %d", m.Seq) || m.TS != sent[m.Seq].TS {
			t.Errorf("message %+v", m)
		}
	}
	r = pull(t, s, PullReq{UID: b, Conv: conv, Limit: 2})
	wantSeqs(t, r.Msgs, 1, 2)
	if !r.More {
		t.Error("More = false at limit 2, want true")
	}
	wantSeqs(t, pull(t, s, PullReq{UID: b, Conv: conv, AfterSeq: -7}).Msgs, 1, 2, 3, 4, 5)
}

// Review Focus 5: whole messages only, at least one, and More.
func TestPullStopsAtTheByteCap(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	for i := 0; i < 6; i++ {
		send(t, s, conv, a, bytes.Repeat([]byte("x"), 6144))
	}
	r := pull(t, s, PullReq{UID: a, Conv: conv})
	wantSeqs(t, r.Msgs, 1, 2, 3, 4, 5)
	if !r.More {
		t.Error("More = false after the byte cap, want true")
	}
	r = pull(t, s, PullReq{UID: a, Conv: conv, AfterSeq: 5})
	wantSeqs(t, r.Msgs, 6)
	if r.More {
		t.Error("More = true on the last message, want false")
	}

	cfg := DefaultConfig()
	cfg.MaxPullBytes = 100
	small := newStoreWith(t, cfg)
	conv2, a2, _ := single(t)
	send(t, small, conv2, a2, bytes.Repeat([]byte("x"), 500))
	send(t, small, conv2, a2, []byte("y"))
	r = pull(t, small, PullReq{UID: a2, Conv: conv2})
	wantSeqs(t, r.Msgs, 1)
	if !r.More {
		t.Error("More = false with a 100-byte cap, want true")
	}
}

func TestPullHonoursJoin(t *testing.T) {
	s := newStore(t)
	conv := group(t)
	a, b := uid(), uid()
	putGroupHead(t, s, conv, map[string]int64{a: 1, b: 4})
	for i := 0; i < 6; i++ {
		send(t, s, conv, a, []byte("x"))
	}
	wantSeqs(t, pull(t, s, PullReq{UID: b, Conv: conv}).Msgs, 4, 5, 6)
	wantSeqs(t, pull(t, s, PullReq{UID: a, Conv: conv}).Msgs, 1, 2, 3, 4, 5, 6)
}

func TestPullByANonMemberIsNotMember(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv := group(t)
	a := uid()
	putGroupHead(t, s, conv, map[string]int64{a: 1})
	sconv, _, _ := single(t)
	for name, r := range map[string]PullReq{
		"group without c":    {AppID: "app", UID: uid(), Conv: conv},
		"single by c":        {AppID: "app", UID: uid(), Conv: sconv},
		"group with no head": {AppID: "app", UID: a, Conv: group(t)},
	} {
		if _, err := s.Pull(ctx, r); !errors.Is(err, ErrNotMember) {
			t.Errorf("%s: %v, want ErrNotMember", name, err)
		}
	}
}

// Review Focus 4.
func TestPullOtherAppidIsNotMember(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	conv, _ := SingleConv("app1", a, b)
	if _, err := s.Send(context.Background(), SendReq{AppID: "app1", From: a, Conv: conv, Cmid: "c", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pull(context.Background(), PullReq{AppID: "app2", UID: a, Conv: conv}); !errors.Is(err, ErrNotMember) {
		t.Fatalf("error = %v, want ErrNotMember", err)
	}
}

func TestPullOfASingleConvWithNoMessages(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	r := pull(t, s, PullReq{UID: a, Conv: conv})
	if len(r.Msgs) != 0 || r.More {
		t.Fatalf("Pull = %+v, want empty", r)
	}
}

func TestMarkFanned(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv, a, _ := single(t)
	for i := 0; i < 3; i++ {
		send(t, s, conv, a, []byte("x"))
	}
	if err := s.MarkFanned(ctx, conv, 2); err != nil {
		t.Fatal(err)
	}
	for _, m := range pull(t, s, PullReq{UID: a, Conv: conv}).Msgs {
		if m.Fanned != (m.Seq == 2) {
			t.Errorf("seq %d fanned = %v", m.Seq, m.Fanned)
		}
	}
	n, err := s.msgs.CountDocuments(ctx, bson.D{{Key: "fanned", Value: false}, {Key: "conv", Value: conv}})
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("%d documents with fanned false, want 2", n)
	}
	if err := s.MarkFanned(ctx, conv, 0); !errors.Is(err, ErrBadRequest) {
		t.Errorf("MarkFanned(seq 0) = %v, want ErrBadRequest", err)
	}
}

// Spec, Why order is safe: a pull never skips a message that commits later.
func TestPullDuringConcurrentSendsSeesNoGap(t *testing.T) {
	s := newStore(t)
	conv := group(t)
	senders := []string{uid(), uid(), uid(), uid()}
	members := map[string]int64{}
	for _, u := range senders {
		members[u] = 1
	}
	putGroupHead(t, s, conv, members)

	var wg sync.WaitGroup
	errs := make(chan error, len(senders))
	for _, u := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				_, err := s.Send(context.Background(), SendReq{AppID: "app", From: u, Conv: conv, Cmid: uid(), Body: []byte("x")})
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}

	deadline := time.Now().Add(60 * time.Second)
	var last int64
	for last < 100 {
		if time.Now().After(deadline) {
			t.Fatalf("pulled up to seq %d in 60s, want 100", last)
		}
		r := pull(t, s, PullReq{UID: senders[0], Conv: conv, AfterSeq: last})
		for _, m := range r.Msgs {
			if m.Seq != last+1 {
				t.Fatalf("gap: seq %d after %d", m.Seq, last)
			}
			last = m.Seq
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("send: %v", err)
	}
}

// wantPage checks a pull's seqs and More.
func wantPage(t testing.TB, s *Store, r PullReq, more bool, want ...int64) {
	t.Helper()
	res := pull(t, s, r)
	if fmt.Sprint(seqsOf(res.Msgs)) != fmt.Sprint(want) || res.More != more {
		t.Fatalf("Pull(after %d, limit %d) = %v more %v, want %v more %v", r.AfterSeq, r.Limit, seqsOf(res.Msgs), res.More, want, more)
	}
}

func wantNotMember(t testing.TB, s *Store, r PullReq) {
	t.Helper()
	r.AppID = "app"
	if _, err := s.Pull(context.Background(), r); !errors.Is(err, ErrNotMember) {
		t.Fatalf("Pull(%+v): %v, want ErrNotMember", r, err)
	}
}

// Spec, Pull: a former member reads up to its left seq; no fan-out is needed.
func TestRemovedMemberPullsUpToLeft(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	send(t, s, g, a, []byte("x"))
	send(t, s, g, a, []byte("x"))
	if r := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{b}}); r.Seq != 4 {
		t.Fatalf("remove = %+v, want seq 4", r)
	}
	send(t, s, g, a, []byte("x"))

	wantPage(t, s, PullReq{UID: b, Conv: g}, false, 1, 2, 3, 4)
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 2}, false, 3, 4)
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 4}, false)
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 9}, false)
	wantPage(t, s, PullReq{UID: b, Conv: g, Limit: 2}, true, 1, 2)
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 2, Limit: 2}, false, 3, 4)
	ch, err := DecodeChange(getMsg(t, s, g, 4).Body)
	if err != nil {
		t.Fatal(err)
	}
	wantChange(t, ch, change(clientpb.GroupOp_GROUP_OP_REMOVE, a, []string{b}, ""))
}

// Spec, Verification: a new member cannot pull before its join.
func TestNewMemberCannotPullBeforeJoin(t *testing.T) {
	s := newStore(t)
	a, b, c := uid(), uid(), uid()
	g := create(t, s, a, b).Conv
	send(t, s, g, a, []byte("x"))
	send(t, s, g, a, []byte("x"))
	if r := grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: g, UIDs: []string{c}}); r.Seq != 4 {
		t.Fatalf("add = %+v, want seq 4", r)
	}
	send(t, s, g, a, []byte("x"))
	wantPage(t, s, PullReq{UID: c, Conv: g}, false, 4, 5)
}

func TestRejoinPullsFromTheNewJoin(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	g := create(t, s, a, b).Conv
	send(t, s, g, a, []byte("x"))
	for _, op := range []clientpb.GroupOp{clientpb.GroupOp_GROUP_OP_REMOVE, clientpb.GroupOp_GROUP_OP_ADD} {
		r := grp(t, s, GroupReq{Actor: a, Op: op, Conv: g, UIDs: []string{b}})
		fanOutChange(t, s, g, r.Seq, r.Members, r.Change)
		send(t, s, g, a, []byte("x"))
	}
	if err := s.FanOut(context.Background(), "app", g, 6, []string{a, b}); err != nil {
		t.Fatal(err)
	}
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 2}, false, 5, 6)
	wantEntry(t, s, b, g, 6, 5, 3, true)

	if r := grp(t, s, GroupReq{Actor: b, Op: clientpb.GroupOp_GROUP_OP_LEAVE, Conv: g}); r.Seq != 7 {
		t.Fatalf("leave = %+v, want seq 7", r)
	}
	wantPage(t, s, PullReq{UID: b, Conv: g, AfterSeq: 2}, false, 5, 6, 7)
	if h, _ := getHead(t, s, g); h.Former[b] != (Former{Join: 5, Left: 7}) {
		t.Fatalf("former b = %+v, want {5 7}", h.Former[b])
	}
}

func TestDroppedFormerMemberIsNotMember(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxGroupFormer = 1
	s := newStoreWith(t, cfg)
	a, b, c := uid(), uid(), uid()
	g := create(t, s, a, b, c).Conv
	for _, u := range []string{b, c} {
		grp(t, s, GroupReq{Actor: a, Op: clientpb.GroupOp_GROUP_OP_REMOVE, Conv: g, UIDs: []string{u}})
	}
	wantNotMember(t, s, PullReq{UID: b, Conv: g})
	wantPage(t, s, PullReq{UID: c, Conv: g}, false, 1, 2, 3)
}

func TestOneToOneNonMemberStillNotMember(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	send(t, s, conv, a, []byte("x"))
	wantNotMember(t, s, PullReq{UID: uid(), Conv: conv})
}
