package loadgen

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/sdk"
)

const testConv = "s:im:a:b"

// um is a user message.
func um(seq int64, from string, ts int64) *clientpb.Message {
	return &clientpb.Message{Seq: seq, From: from, Ts: ts, Kind: clientpb.MsgKind_MSG_KIND_USER}
}

func sysMsg(seq, ts int64) *clientpb.Message {
	return &clientpb.Message{Seq: seq, From: "u2", Ts: ts, Kind: clientpb.MsgKind_MSG_KIND_SYSTEM}
}

func msgs(m ...*clientpb.Message) []*clientpb.Message { return m }

// steadyClient is a client online with its first sync done.
func steadyClient(t *testing.T) (*msgRec, *msgClient) {
	t.Helper()
	r := newMsgRec()
	m := newMsgClient(r, "me", 1000)
	m.setOnline(true)
	if !m.syncDone(nil) {
		t.Fatal("syncDone: first = false")
	}
	return r, m
}

func TestSeqSetAddAndCount(t *testing.T) {
	s := &seqSet{lo: 10}
	for _, seq := range []int64{11, 12, 75, 10, 12} {
		s.add(seq)
	}
	for _, c := range []struct{ from, to, want int64 }{{11, 75, 3}, {13, 74, 0}, {1, 100, 3}} {
		if got := s.count(c.from, c.to); got != c.want {
			t.Errorf("count(%d, %d) = %d, want %d", c.from, c.to, got, c.want)
		}
	}
}

// Live messages are timed by path; own and system ones are counted, not timed.
func TestMessagesAreTimedByPath(t *testing.T) {
	r, m := steadyClient(t)
	m.messages(testConv, msgs(um(1, "u2", 4900)), false, 5000)
	st := r.stats()
	if st.Inline.N != 1 || st.Inline.Max != 100 || st.Received["inline"] != 1 {
		t.Fatalf("inline: %+v, received %v", st.Inline, st.Received)
	}
	m.pull(testConv, 1, sdk.PullNotify)
	m.messages(testConv, msgs(um(2, "u2", 4800)), true, 5000)
	st = r.stats()
	if st.Pulled.N != 1 || st.Pulled.Max != 200 || st.Received["pulled"] != 1 {
		t.Fatalf("pulled: %+v, received %v", st.Pulled, st.Received)
	}
	m.messages(testConv, msgs(um(3, "me", 4900)), true, 5000)
	m.messages(testConv, msgs(sysMsg(4, 4900)), false, 5000)
	st = r.stats()
	if st.Received["own"] != 1 || st.Received["system"] != 1 {
		t.Fatalf("received %v", st.Received)
	}
	if st.Inline.N != 1 || st.Pulled.N != 1 || st.Catchup.N != 0 {
		t.Fatalf("own or system timed: inline %+v pulled %+v catchup %+v", st.Inline, st.Pulled, st.Catchup)
	}
	if st.Pulls["notify"] != 1 {
		t.Fatalf("pulls %v", st.Pulls)
	}

	// A Ts later than now is a sample of 0.
	r, m = steadyClient(t)
	m.messages(testConv, msgs(um(1, "u2", 6000)), false, 5000)
	if st := r.stats(); st.Inline.N != 1 || st.Inline.Max != 0 {
		t.Fatalf("future Ts: %+v", st.Inline)
	}
}

// 4b minor 10: history up to the start-up Last is counted, never timed.
func TestStartupHistoryIsCountedNotTimed(t *testing.T) {
	r := newMsgRec()
	m := newMsgClient(r, "me", 1000)
	m.setOnline(true)
	m.synced([]sdk.Conv{{ID: testConv, Last: 5}})
	m.pull(testConv, 0, sdk.PullCatchup)
	if st := r.stats(); st.RepullPulls != 0 || st.Pulls["catchup"] != 1 {
		t.Fatalf("before the first sync: repull %d, pulls %v", st.RepullPulls, st.Pulls)
	}
	m.syncDone(nil)
	if st := r.stats(); st.RepullPulls != 1 || st.Pulls["catchup"] != 1 {
		t.Fatalf("after the first sync: repull %d, pulls %v", st.RepullPulls, st.Pulls)
	}
	var page []*clientpb.Message
	for seq := int64(1); seq <= 6; seq++ {
		page = append(page, um(seq, "u2", 4000))
	}
	m.messages(testConv, page, true, 5000)
	st := r.stats()
	if st.RepullMsgs != 5 || st.Catchup.N != 1 || st.TimedBeforeStart != 0 || st.Inline.N+st.Pulled.N != 0 {
		t.Fatalf("repull msgs %d, catchup %+v, before start %d", st.RepullMsgs, st.Catchup, st.TimedBeforeStart)
	}
	m.pull(testConv, 5, sdk.PullNotify)
	if st := r.stats(); st.RepullPulls != 1 {
		t.Fatalf("a pull at the start-up Last counted as a repull: %d", st.RepullPulls)
	}
}

// Messages delivered before the first sync completes are classified once it does.
func TestEarlyMessagesAreClassifiedAtTheFirstSync(t *testing.T) {
	for _, c := range []struct {
		last, inline, repull, before int64
	}{{2, 1, 0, 1}, {3, 0, 1, 0}} {
		t.Run(fmt.Sprint("last", c.last), func(t *testing.T) {
			r := newMsgRec()
			m := newMsgClient(r, "me", 1000)
			m.setOnline(true)
			m.messages(testConv, msgs(um(3, "u2", 900)), false, 5000)
			st := r.stats()
			if st.Inline.N != 0 || st.RepullMsgs != 0 || st.TimedBeforeStart != 0 || len(st.Received) != 0 {
				t.Fatalf("counted before the first sync: %+v", st)
			}
			m.synced([]sdk.Conv{{ID: testConv, Last: c.last}})
			m.syncDone(nil)
			st = r.stats()
			if st.Inline.N != c.inline || st.RepullMsgs != c.repull || st.TimedBeforeStart != c.before {
				t.Fatalf("inline %d repull %d before start %d, want %d %d %d",
					st.Inline.N, st.RepullMsgs, st.TimedBeforeStart, c.inline, c.repull, c.before)
			}
			if c.inline == 1 && st.Inline.Max != 4100 {
				t.Fatalf("early latency %d, want 4100 (taken at arrival)", st.Inline.Max)
			}
		})
	}
}

// Review Focus 3.
func TestLossSendsPullsToCatchupUntilTheNextSync(t *testing.T) {
	r, m := steadyClient(t)
	m.setOnline(false)
	m.setOnline(true)
	m.pull(testConv, 0, sdk.PullNotify)
	m.messages(testConv, msgs(um(1, "u2", 4900)), true, 5000)
	m.messages(testConv, msgs(um(2, "u2", 4900)), false, 5000)
	if st := r.stats(); st.Catchup.N != 1 || st.Inline.N != 1 || st.Pulled.N != 0 {
		t.Fatalf("after a loss: catchup %d inline %d pulled %d", st.Catchup.N, st.Inline.N, st.Pulled.N)
	}
	if m.syncDone(nil) {
		t.Fatal("second syncDone: first = true")
	}
	m.pull(testConv, 2, sdk.PullNotify)
	m.messages(testConv, msgs(um(3, "u2", 4900)), true, 5000)
	if st := r.stats(); st.Pulled.N != 1 {
		t.Fatalf("after the next sync: pulled %d", st.Pulled.N)
	}
	m.pull(testConv, 3, sdk.PullCatchup)
	m.messages(testConv, msgs(um(4, "u2", 4900)), true, 5000)
	if st := r.stats(); st.Catchup.N != 2 || st.Pulled.N != 1 {
		t.Fatalf("catch-up pull while steady: catchup %d pulled %d", st.Catchup.N, st.Pulled.N)
	}
}

func TestDuplicatesAreCountedOnce(t *testing.T) {
	r, m := steadyClient(t)
	for _, seq := range []int64{1, 2, 2, 1} {
		m.messages(testConv, msgs(um(seq, "u2", 4900)), false, 5000)
	}
	if st := r.stats(); st.Duplicates != 2 || st.Inline.N != 2 || st.Received["inline"] != 2 {
		t.Fatalf("duplicates %d, inline %d", st.Duplicates, st.Inline.N)
	}
}

// The gap count: own sends fill their seqs; join bounds a group joined late.
func TestEndTargetAndMissing(t *testing.T) {
	const group, left = "g:im:g1", "g:im:g2"
	_, m := steadyClient(t)
	for _, seq := range []int64{1, 2, 4} {
		m.messages(testConv, msgs(um(seq, "u2", 4900)), false, 5000)
	}
	m.sent(testConv, 3)
	m.messages(group, msgs(um(8, "u2", 4900), um(9, "u2", 4900)), false, 5000)
	convs := []sdk.Conv{
		{ID: group, Join: 7, Last: 9},
		{ID: left, Join: 3, Left: 5, Last: 9},
		{ID: testConv, Join: 1, Last: 5},
	}
	behind := m.endTarget(convs)
	if !slices.Equal(behind, []string{group, testConv}) {
		t.Fatalf("behind %v", behind)
	}
	if c, n := m.missing(); c != 2 || n != 2 {
		t.Fatalf("missing (%d, %d), want (2, 2)", c, n)
	}
	m.messages(testConv, msgs(um(5, "u2", 4900)), false, 5000)
	if c, n := m.missing(); c != 1 || n != 1 {
		t.Fatalf("after seq 5: missing (%d, %d), want (1, 1)", c, n)
	}
	m.messages(group, msgs(um(7, "u2", 4900)), false, 5000) // a duplicate: does not fill seq 7
	if c, n := m.missing(); c != 1 || n != 1 {
		t.Fatalf("a duplicate filled a gap: missing (%d, %d)", c, n)
	}

	// The start-up Last bounds the target from below.
	r := newMsgRec()
	m = newMsgClient(r, "me", 1000)
	m.setOnline(true)
	m.synced([]sdk.Conv{{ID: testConv, Join: 1, Last: 4}})
	m.syncDone(nil)
	m.messages(testConv, msgs(um(5, "u2", 4900), um(6, "u2", 4900)), false, 5000)
	if behind := m.endTarget([]sdk.Conv{{ID: testConv, Join: 1, Last: 6}}); len(behind) != 0 {
		t.Fatalf("behind %v", behind)
	}
	if c, n := m.missing(); c != 0 || n != 0 {
		t.Fatalf("missing (%d, %d), want (0, 0)", c, n)
	}
}

func TestGroupIsTheSmallestActiveGroupConv(t *testing.T) {
	m := newMsgClient(newMsgRec(), "me", 1000)
	if m.groupConv() != "" {
		t.Fatalf("group %q before any page", m.groupConv())
	}
	m.synced([]sdk.Conv{
		{ID: "s:im:a:b"},
		{ID: "g:im:bbb", Join: 2},
		{ID: "g:im:aaa", Join: 2, Left: 3},
		{ID: "g:im:ccc", Join: 2},
	})
	if g := m.groupConv(); g != "g:im:bbb" {
		t.Fatalf("group %q, want g:im:bbb", g)
	}
	m.synced([]sdk.Conv{{ID: "g:im:abc", Join: 2}})
	if g := m.groupConv(); g != "g:im:bbb" {
		t.Fatalf("group changed to %q once set", g)
	}

	m = newMsgClient(newMsgRec(), "me", 1000)
	m.setGroup("g:im:zzz")
	m.synced([]sdk.Conv{{ID: "g:im:bbb", Join: 2}})
	if g := m.groupConv(); g != "g:im:zzz" {
		t.Fatalf("group %q, want g:im:zzz", g)
	}
}

func TestFailReason(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{&sdk.MsgError{Code: clientpb.MsgCode_MSG_CODE_NOT_MEMBER}, "MSG_CODE_NOT_MEMBER"},
		{fmt.Errorf("send: %w", &sdk.MsgError{Code: clientpb.MsgCode_MSG_CODE_TOO_LARGE}), "MSG_CODE_TOO_LARGE"},
		{context.DeadlineExceeded, "timeout"},
		{fmt.Errorf("send: %w", context.DeadlineExceeded), "timeout"},
		{sdk.ErrClosed, "closed"},
		{sdk.ErrLoggedOut, "closed"},
		{errors.New("x"), "error"},
	} {
		if got := failReason(c.err); got != c.want {
			t.Errorf("failReason(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

func TestMsgRecCountersAndStats(t *testing.T) {
	r := newMsgRec()
	st := r.stats()
	if st.GroupsFailed == nil || st.SendsOK == nil || st.SendsFailed == nil || st.Skipped == nil ||
		st.Received == nil || st.Pulls == nil {
		t.Fatalf("a nil map: %+v", st)
	}
	if st.Inline.N != 0 || st.Inline.Max != -1 {
		t.Fatalf("empty dist %+v", st.Inline)
	}
	r.sendOK("one2one")
	r.sendOK("group")
	r.sendOK("group")
	r.sendFailed("timeout")
	r.skip("offline")
	r.groupCreated(nil)
	r.groupCreated(&sdk.MsgError{Code: clientpb.MsgCode_MSG_CODE_NOT_MEMBER})
	r.end(EndCheck{Done: true, Clients: 3})
	st = r.stats()
	if st.SendsOK["one2one"] != 1 || st.SendsOK["group"] != 2 || st.SendsFailed["timeout"] != 1 ||
		st.Skipped["offline"] != 1 || st.GroupsCreated != 1 || st.GroupsFailed["MSG_CODE_NOT_MEMBER"] != 1 ||
		!st.End.Done || st.End.Clients != 3 {
		t.Fatalf("stats %+v", st)
	}
	st.SendsOK["one2one"] = 99
	if r.stats().SendsOK["one2one"] != 1 {
		t.Fatal("stats shares its maps with the record")
	}
}

// count agrees with a plain count over ranges that cross word edges.
func TestSeqSetCountMatchesAPlainCount(t *testing.T) {
	s := &seqSet{lo: 3}
	in := map[int64]bool{}
	for seq := int64(1); seq <= 300; seq++ {
		if seq%3 == 0 || seq%7 == 0 {
			s.add(seq)
			in[seq] = seq > 3
		}
	}
	for from := int64(0); from <= 310; from += 13 {
		for to := from - 1; to <= 320; to += 17 {
			var want int64
			for seq := from; seq <= to; seq++ {
				if in[seq] {
					want++
				}
			}
			if got := s.count(from, to); got != want {
				t.Fatalf("count(%d, %d) = %d, want %d", from, to, got, want)
			}
		}
	}
}
