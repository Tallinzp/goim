package msgstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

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
