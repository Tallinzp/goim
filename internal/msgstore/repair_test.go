package msgstore

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestMembersAtSeq(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	conv, a, b := single(t)
	uids, mver, err := s.Members(ctx, conv, 9)
	if err != nil || fmt.Sprint(uids) != fmt.Sprint([]string{a, b}) || mver != 0 {
		t.Fatalf("single: %v %d %v", uids, mver, err)
	}
	if _, ok := getHead(t, s, conv); ok {
		t.Fatal("Members created a head")
	}
	g := group(t)
	ua, ub, uc := "ua"+uid(), "ub"+uid(), "uc"+uid()
	putGroupHead(t, s, g, map[string]int64{ua: 1, ub: 1, uc: 5})
	for _, tc := range []struct {
		seq  int64
		want []string
	}{{4, []string{ua, ub}}, {5, []string{ua, ub, uc}}} {
		uids, mver, err := s.Members(ctx, g, tc.seq)
		if err != nil || fmt.Sprint(uids) != fmt.Sprint(tc.want) || mver != 1 {
			t.Errorf("group at %d: %v %d %v, want %v mver 1", tc.seq, uids, mver, err, tc.want)
		}
	}
	if uids, _, err := s.Members(ctx, group(t), 1); err != nil || len(uids) != 0 {
		t.Errorf("group without a head: %v %v", uids, err)
	}
}

func TestClaimUnfanned(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	real := s.now
	at := func(d time.Duration) { s.now = func() time.Time { return real().Add(d) } }
	claim := func() (Unfanned, bool) {
		t.Helper()
		u, ok, err := s.ClaimUnfanned(ctx, 10*time.Second, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return u, ok
	}
	conv, a, _ := single(t)
	at(-11 * time.Second)
	r := send(t, s, conv, a, []byte("x"))
	at(0)
	if u, ok := claim(); !ok || u.Conv != conv || u.Seq != r.Seq || u.Kind != KindUser {
		t.Fatalf("first claim: %+v %v", u, ok)
	}
	if u, ok := claim(); ok {
		t.Fatalf("claimed twice: %+v", u)
	}
	at(31 * time.Second)
	if _, ok := claim(); !ok {
		t.Fatal("an old claim was not taken again")
	}
	if err := s.MarkFanned(ctx, conv, r.Seq); err != nil {
		t.Fatal(err)
	}
	at(70 * time.Second)
	if u, ok := claim(); ok {
		t.Fatalf("claimed a fanned message: %+v", u)
	}

	at(65 * time.Second)
	send(t, s, conv, a, []byte("new")) // 5s old at +70s
	at(70 * time.Second)
	if u, ok := claim(); ok {
		t.Fatalf("claimed a 5s old message: %+v", u)
	}

	c2, b1, _ := single(t)
	c3, b2, _ := single(t)
	at(100 * time.Second)
	older := send(t, s, c3, b2, []byte("older"))
	at(101 * time.Second)
	send(t, s, c2, b1, []byte("newer"))
	at(200 * time.Second)
	got := []string{}
	for {
		u, ok := claim()
		if !ok {
			break
		}
		got = append(got, fmt.Sprint(u.Conv, "/", u.Seq))
	}
	if len(got) != 3 || got[1] != fmt.Sprint(c3, "/", older.Seq) {
		t.Fatalf("claim order %v, want the +65s message, then %s, then %s", got, c3, c2)
	}
}

func TestBacklog(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if n, ts, err := s.Backlog(ctx); err != nil || n != 0 || ts != 0 {
		t.Fatalf("empty: %d %d %v", n, ts, err)
	}
	conv, a, _ := single(t)
	r1 := send(t, s, conv, a, []byte("1"))
	send(t, s, conv, a, []byte("2"))
	n, ts, err := s.Backlog(ctx)
	if err != nil || n < 2 || ts > r1.TS || ts == 0 {
		t.Fatalf("Backlog = %d %d %v, want ≥ 2 and ≤ %d", n, ts, err, r1.TS)
	}
}

func TestClaimUnfannedReturnsTheBody(t *testing.T) {
	s := newStore(t)
	created := create(t, s, uid(), uid())
	time.Sleep(5 * time.Millisecond)
	u, ok, err := s.ClaimUnfanned(context.Background(), time.Millisecond, 30*time.Second)
	if err != nil || !ok || u.Conv != created.Conv || u.Seq != 1 || u.Kind != KindSystem {
		t.Fatalf("claim = %+v %v %v", u, ok, err)
	}
	ch, err := DecodeChange(u.Body)
	if err != nil {
		t.Fatal(err)
	}
	wantChange(t, ch, created.Change)
}
