package msgstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSendAssignsConsecutiveSeqs(t *testing.T) {
	s := newStore(t)
	conv, a, b := single(t)
	for want := int64(1); want <= 3; want++ {
		r := send(t, s, conv, a, []byte("hi"))
		if r.Seq != want || r.Dup || r.Fanned || r.Type != TypeSingle || r.MVer != 0 {
			t.Fatalf("send %d = %+v", want, r)
		}
	}
	h, ok := getHead(t, s, conv)
	if !ok || h.Next != 3 || h.Type != TypeSingle || h.MVer != 0 || len(h.Members) != 2 ||
		h.Members[a] != 0 || h.Members[b] != 0 {
		t.Fatalf("head = %+v (found %v)", h, ok)
	}
	cur, err := s.msgs.Find(context.Background(), bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: bson.D{{Key: "$gt", Value: 0}}}})
	if err != nil {
		t.Fatal(err)
	}
	var msgs []Message
	if err := cur.All(context.Background(), &msgs); err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 3 {
		t.Fatalf("%d messages, want 3", len(msgs))
	}
	for _, m := range msgs {
		if m.Fanned || m.Kind != KindUser || m.From != a || m.FromDev != "d-"+a {
			t.Errorf("message %+v", m)
		}
		if want := time.UnixMilli(m.TS).Add(30 * 24 * time.Hour); !m.Exp.Equal(want) {
			t.Errorf("seq %d exp = %v, want %v", m.Seq, m.Exp, want)
		}
	}
}

func TestSendDedupReturnsTheSameSeq(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv, a, b := single(t)
	first, err := s.Send(ctx, SendReq{AppID: "app", From: a, Conv: conv, Cmid: "c1", Body: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.Send(ctx, SendReq{AppID: "app", From: a, Conv: conv, Cmid: "c1", Body: []byte("two")})
	if err != nil {
		t.Fatal(err)
	}
	if !again.Dup || again.Seq != first.Seq || again.TS != first.TS || again.MVer != 0 {
		t.Fatalf("resend = %+v, first = %+v", again, first)
	}
	if n := countMsgs(t, s, conv, bson.D{{Key: "cmid", Value: "c1"}}); n != 1 {
		t.Fatalf("%d messages with cmid c1, want 1", n)
	}
	if h, _ := getHead(t, s, conv); h.Next != 1 {
		t.Fatalf("head next = %d, want 1", h.Next)
	}
	other, err := s.Send(ctx, SendReq{AppID: "app", From: b, Conv: conv, Cmid: "c1", Body: []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if other.Dup || other.Seq != 2 {
		t.Fatalf("the other uid's c1 = %+v, want a new message at seq 2", other)
	}
}

// Review Focus 2: a client retry that crosses its first try.
func TestConcurrentDuplicateSendsStoreOnce(t *testing.T) {
	s, log := newCountingStore(t)
	conv, a, _ := single(t)
	res := make([]SendResult, 8)
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for i := range res {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res[i], errs[i] = s.Send(context.Background(), SendReq{AppID: "app", From: a, Conv: conv, Cmid: "same", Body: []byte("x")})
		}()
	}
	wg.Wait()
	dups := 0
	for i, r := range res {
		if errs[i] != nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
		if r.Seq != 1 {
			t.Errorf("send %d seq = %d, want 1", i, r.Seq)
		}
		if r.Dup {
			dups++
		}
	}
	if dups != 7 {
		t.Errorf("%d dedup hits, want 7", dups)
	}
	if n := countMsgs(t, s, conv, bson.D{{Key: "seq", Value: bson.D{{Key: "$gt", Value: 0}}}}); n != 1 {
		t.Errorf("%d messages stored, want 1", n)
	}
	if h, _ := getHead(t, s, conv); h.Next != 1 {
		t.Errorf("head next = %d, want 1", h.Next)
	}
	t.Logf("retries: %v", log.counts())
	log.checkKeys(t)
}

// Review Focus 1: two first sends to a new conversation both upsert the head.
func TestConcurrentFirstSendsShareOneHead(t *testing.T) {
	s, log := newCountingStore(t)
	conv, a, _ := single(t)
	seqs := make([]int64, 8)
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for i := range seqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r SendResult
			r, errs[i] = s.Send(context.Background(), SendReq{AppID: "app", From: a, Conv: conv, Cmid: uid(), Body: []byte("x")})
			seqs[i] = r.Seq
		}()
	}
	wg.Wait()
	seen := map[int64]bool{}
	for i, q := range seqs {
		if errs[i] != nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
		seen[q] = true
	}
	for q := int64(1); q <= 8; q++ {
		if !seen[q] {
			t.Errorf("seqs %v: %d missing", seqs, q)
		}
	}
	if n := countMsgs(t, s, conv, bson.D{{Key: "seq", Value: 0}}); n != 1 {
		t.Errorf("%d heads, want 1", n)
	}
	t.Logf("retries: %v", log.counts())
	log.checkKeys(t)
}

// Review Focus 3: the msg pod's clock goes back.
func TestTimestampNeverDecreases(t *testing.T) {
	s := newStore(t)
	conv, a, _ := single(t)
	T := time.UnixMilli(1_900_000_000_000)
	clock := []time.Time{T, T.Add(-5 * time.Second), T.Add(time.Millisecond)}
	var mu sync.Mutex
	i := 0
	s.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock[i]
	}
	var got []int64
	for i = 0; i < len(clock); i++ {
		got = append(got, send(t, s, conv, a, []byte("x")).TS)
	}
	want := []int64{T.UnixMilli(), T.UnixMilli(), T.UnixMilli() + 1}
	for k := range want {
		if got[k] != want[k] {
			t.Fatalf("ts = %v, want %v", got, want)
		}
	}
}

func TestGroupSendNeedsMembership(t *testing.T) {
	s := newStore(t)
	conv := group(t)
	a, b, c := uid(), uid(), uid()
	putGroupHead(t, s, conv, map[string]int64{a: 1, b: 1})
	r := send(t, s, conv, a, []byte("x"))
	if r.Seq != 1 || r.MVer != 1 || r.Type != TypeGroup {
		t.Fatalf("member send = %+v", r)
	}
	_, err := s.Send(context.Background(), SendReq{AppID: "app", From: c, Conv: conv, Cmid: "c", Body: []byte("x")})
	if !errors.Is(err, ErrNotMember) {
		t.Fatalf("non-member send error = %v, want ErrNotMember", err)
	}
	if h, _ := getHead(t, s, conv); h.Next != 1 {
		t.Fatalf("head next = %d after a refused send, want 1", h.Next)
	}
	_, err = s.Send(context.Background(), SendReq{AppID: "app", From: a, Conv: group(t), Cmid: "c", Body: []byte("x")})
	if !errors.Is(err, ErrNotMember) {
		t.Fatalf("send to a group with no head: error = %v, want ErrNotMember", err)
	}
}

// Review Focus 4: the appids never mix.
func TestSendToAnotherAppidsConversationIsNotMember(t *testing.T) {
	s := newStore(t)
	a, b := uid(), uid()
	conv, _ := SingleConv("app1", a, b)
	_, err := s.Send(context.Background(), SendReq{AppID: "app2", From: a, Conv: conv, Cmid: "c", Body: []byte("x")})
	if !errors.Is(err, ErrNotMember) {
		t.Fatalf("error = %v, want ErrNotMember", err)
	}
	if n := countMsgs(t, s, conv, nil); n != 0 {
		t.Fatalf("%d documents stored, want 0", n)
	}
}

func TestSingleSendByAThirdUserIsNotMember(t *testing.T) {
	s := newStore(t)
	conv, _, _ := single(t)
	_, err := s.Send(context.Background(), SendReq{AppID: "app", From: uid(), Conv: conv, Cmid: "c", Body: []byte("x")})
	if !errors.Is(err, ErrNotMember) {
		t.Fatalf("error = %v, want ErrNotMember", err)
	}
	if _, ok := getHead(t, s, conv); ok {
		t.Fatal("a head was created")
	}
}

func TestSendRejectsBadInput(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv, a, _ := single(t)
	req := func(cmid string, body []byte, conv string) SendReq {
		return SendReq{AppID: "app", From: a, Conv: conv, Cmid: cmid, Body: body}
	}
	if _, err := s.Send(ctx, req("big", bytes.Repeat([]byte("x"), 6145), conv)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("6,145-byte body: %v, want ErrTooLarge", err)
	}
	if _, err := s.Send(ctx, req("fits", bytes.Repeat([]byte("x"), 6144), conv)); err != nil {
		t.Errorf("6,144-byte body: %v", err)
	}
	for name, r := range map[string]SendReq{
		"65-byte cmid": req(strings.Repeat("c", 65), []byte("x"), conv),
		"empty cmid":   req("", []byte("x"), conv),
		"conv nope":    req("c", []byte("x"), "nope"),
	} {
		if _, err := s.Send(ctx, r); !errors.Is(err, ErrBadRequest) {
			t.Errorf("%s: %v, want ErrBadRequest", name, err)
		}
	}
}
