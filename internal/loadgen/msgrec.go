package loadgen

import (
	"context"
	"errors"
	"maps"
	"math/bits"
	"strings"
	"sync"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/sdk"
)

// MsgStats is the messaging part of Stats (sdk mode with SendEvery > 0).
type MsgStats struct {
	GroupsCreated    int64            `json:"groups_created"`
	GroupsFailed     map[string]int64 `json:"groups_failed"`      // by reason, as SendsFailed
	SendsOK          map[string]int64 `json:"sends_ok"`           // "one2one", "group"
	SendsFailed      map[string]int64 `json:"sends_failed"`       // final code name, "timeout", "closed", "error"
	Skipped          map[string]int64 `json:"skipped"`            // ticks: "offline", "in_flight"
	Received         map[string]int64 `json:"received"`           // live messages: "inline", "pulled", "catchup" (timed), "own", "system" (not timed)
	Pulls            map[string]int64 `json:"pulls"`              // PULL requests by sdk.PullCause name
	RepullMsgs       int64            `json:"repull_msgs"`        // history: seq <= the conv's start-up Last; not timed
	RepullPulls      int64            `json:"repull_pulls"`       // PULLs with after below the start-up Last (also in Pulls)
	Duplicates       int64            `json:"duplicates"`         // a delivered seq at or below the highest delivered
	TimedBeforeStart int64            `json:"timed_before_start"` // self-check: a timed message with Ts before its client started
	Inline           Dist             `json:"ack_to_body_inline"`
	Pulled           Dist             `json:"ack_to_body_pulled"`
	Catchup          Dist             `json:"ack_to_body_catchup"`
	End              EndCheck         `json:"end_check"`
}

// EndCheck is Runner.Finish's result.
type EndCheck struct {
	Done     bool  `json:"done"`
	Clients  int64 `json:"clients"`   // clients checked
	Unsynced int64 `json:"unsynced"`  // no first sync, or the final sync failed: not checked
	CaughtUp int64 `json:"caught_up"` // conversations the end check had to pull (Catchup)
	GapConvs int64 `json:"gap_convs"`
	GapMsgs  int64 `json:"gap_msgs"`
	Ms       int64 `json:"ms"`
}

// msgRec is the run's messaging record. Every method takes one mutex, as
// Recorder does; it never calls into a msgClient.
type msgRec struct {
	mu                                 sync.Mutex
	groupsCreated                      int64
	groupsFailed, sendsOK, sendsFailed map[string]int64
	skipped, received, pulls           map[string]int64
	repullMsgs, repullPulls            int64
	duplicates, timedBeforeStart       int64
	inline, pulled, catchup            *hist
	endCheck                           EndCheck
}

func newMsgRec() *msgRec {
	return &msgRec{
		groupsFailed: map[string]int64{}, sendsOK: map[string]int64{}, sendsFailed: map[string]int64{},
		skipped: map[string]int64{}, received: map[string]int64{}, pulls: map[string]int64{},
		inline: newHist(), pulled: newHist(), catchup: newHist(),
	}
}

func (r *msgRec) sendOK(kind string) {
	r.mu.Lock()
	r.sendsOK[kind]++
	r.mu.Unlock()
}

func (r *msgRec) sendFailed(reason string) {
	r.mu.Lock()
	r.sendsFailed[reason]++
	r.mu.Unlock()
}

func (r *msgRec) skip(reason string) {
	r.mu.Lock()
	r.skipped[reason]++
	r.mu.Unlock()
}

// groupCreated counts a GroupCreate: nil created, else by failReason.
func (r *msgRec) groupCreated(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		r.groupsCreated++
		return
	}
	r.groupsFailed[failReason(err)]++
}

func (r *msgRec) end(e EndCheck) {
	r.mu.Lock()
	r.endCheck = e
	r.mu.Unlock()
}

// stats copies the record; every map is non-nil.
func (r *msgRec) stats() MsgStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return MsgStats{
		GroupsCreated: r.groupsCreated, GroupsFailed: maps.Clone(r.groupsFailed),
		SendsOK: maps.Clone(r.sendsOK), SendsFailed: maps.Clone(r.sendsFailed),
		Skipped: maps.Clone(r.skipped), Received: maps.Clone(r.received), Pulls: maps.Clone(r.pulls),
		RepullMsgs: r.repullMsgs, RepullPulls: r.repullPulls,
		Duplicates: r.duplicates, TimedBeforeStart: r.timedBeforeStart,
		Inline: r.inline.dist(r.inline.n), Pulled: r.pulled.dist(r.pulled.n), Catchup: r.catchup.dist(r.catchup.n),
		End: r.endCheck,
	}
}

// pull counts one PULL; repull: its after is below the start-up Last.
func (r *msgRec) pull(cause sdk.PullCause, repull bool) {
	r.mu.Lock()
	r.pulls[cause.String()]++
	if repull {
		r.repullPulls++
	}
	r.mu.Unlock()
}

func (r *msgRec) repullPull() {
	r.mu.Lock()
	r.repullPulls++
	r.mu.Unlock()
}

// delivered counts the outcome of one delivered message.
func (r *msgRec) delivered(o outcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch o.kind {
	case "duplicate":
		r.duplicates++
		return
	case "history":
		r.repullMsgs++
		return
	}
	r.received[o.kind]++
	var h *hist
	switch o.kind {
	case "inline":
		h = r.inline
	case "pulled":
		h = r.pulled
	case "catchup":
		h = r.catchup
	default:
		return
	}
	h.add(o.ms)
	if o.beforeStart {
		r.timedBeforeStart++
	}
}

// outcome is one message's class: "duplicate", "history", "own", "system",
// or a timed "inline", "pulled", "catchup" with its latency ms.
type outcome struct {
	kind        string
	ms          int64
	beforeStart bool
}

// failReason names a failed Send or GroupCreate for SendsFailed and GroupsFailed.
func failReason(err error) string {
	var me *sdk.MsgError
	switch {
	case errors.As(err, &me):
		return me.Code.String()
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, sdk.ErrClosed), errors.Is(err, sdk.ErrLoggedOut):
		return "closed"
	}
	return "error"
}

// earlyEvent is a pull (msg nil) or a message that came before the first
// completed sync, kept to be applied when it completes.
type earlyEvent struct {
	conv   string
	after  int64 // pull
	msg    *clientpb.Message
	ms     int64 // latency at arrival
	byPull bool
	steady bool
	cause  sdk.PullCause
}

// target is one conversation of the end check: seqs (lo, last].
type target struct{ lo, last int64 }

// msgClient is one client's record. Every method takes mu: the client's
// run loop, its sender and the end check call them. Lock order: mu, then
// rec.mu.
type msgClient struct {
	mu        sync.Mutex
	rec       *msgRec
	uid       string
	startMs   int64
	online    bool
	steady    bool             // online, and a sync completed since the latest loss
	firstDone bool             // the first sync completed
	base      map[string]int64 // conv -> start-up Last
	early     []earlyEvent
	cause     map[string]sdk.PullCause // conv -> cause of its latest pull
	high      map[string]int64         // conv -> highest delivered seq
	convs     map[string]*seqSet       // conv -> live seqs delivered or sent
	group     string
	target    map[string]target
}

func newMsgClient(rec *msgRec, uid string, startMs int64) *msgClient {
	return &msgClient{
		rec: rec, uid: uid, startMs: startMs,
		base: map[string]int64{}, cause: map[string]sdk.PullCause{},
		high: map[string]int64{}, convs: map[string]*seqSet{},
	}
}

// setOnline records a login (true) or a loss (false, which also ends steady).
func (m *msgClient) setOnline(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.online = on
	if !on {
		m.steady = false
	}
}

// synced takes one EventSynced page.
func (m *msgClient) synced(page []sdk.Conv) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := "g:" + AppID + ":"
	setGroup := m.group == ""
	for _, c := range page {
		if !m.firstDone {
			m.base[c.ID] = max(m.base[c.ID], c.Last)
		}
		if setGroup && c.Active() && strings.HasPrefix(c.ID, prefix) && (m.group == "" || c.ID < m.group) {
			m.group = c.ID
		}
	}
}

// syncDone takes Trace.SyncDone; first reports the first completed sync,
// which also applies the early pulls and messages in arrival order.
func (m *msgClient) syncDone(err error) (first bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		return false
	}
	m.steady = m.online
	if m.firstDone {
		return false
	}
	m.firstDone = true
	for _, e := range m.early {
		if e.msg == nil {
			if e.after < m.base[e.conv] {
				m.rec.repullPull()
			}
			continue
		}
		m.rec.delivered(m.classify(e.conv, e.msg, e.ms, e.byPull, e.steady, e.cause))
	}
	m.early = nil
	return true
}

// pull takes Trace.Pull.
func (m *msgClient) pull(conv string, after int64, cause sdk.PullCause) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cause[conv] = cause
	if !m.firstDone {
		m.early = append(m.early, earlyEvent{conv: conv, after: after})
	}
	m.rec.pull(cause, m.firstDone && after < m.base[conv])
}

// messages takes one EventMessages.
func (m *msgClient) messages(conv string, msgs []*clientpb.Message, byPull bool, nowMs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range msgs {
		ms := max(nowMs-msg.Ts, 0)
		if !m.firstDone {
			m.early = append(m.early, earlyEvent{conv: conv, msg: msg, ms: ms, byPull: byPull,
				steady: m.steady, cause: m.cause[conv]})
			continue
		}
		m.rec.delivered(m.classify(conv, msg, ms, byPull, m.steady, m.cause[conv]))
	}
}

// classify sorts one message delivered after the first sync and records its
// live seq. Holds mu.
func (m *msgClient) classify(conv string, msg *clientpb.Message, ms int64, byPull, steady bool, cause sdk.PullCause) outcome {
	if msg.Seq <= m.high[conv] {
		return outcome{kind: "duplicate"}
	}
	m.high[conv] = msg.Seq
	if msg.Seq <= m.base[conv] {
		return outcome{kind: "history"}
	}
	m.seqs(conv).add(msg.Seq)
	switch {
	case msg.From == m.uid:
		return outcome{kind: "own"}
	case msg.Kind != clientpb.MsgKind_MSG_KIND_USER:
		return outcome{kind: "system"}
	}
	o := outcome{kind: "pulled", ms: ms, beforeStart: msg.Ts < m.startMs}
	switch {
	case !byPull:
		o.kind = "inline"
	case cause == sdk.PullCatchup || !steady:
		o.kind = "catchup"
	}
	return o
}

// seqs returns conv's seqSet, made with lo at the current base. Holds mu.
func (m *msgClient) seqs(conv string) *seqSet {
	s := m.convs[conv]
	if s == nil {
		s = &seqSet{lo: m.base[conv]}
		m.convs[conv] = s
	}
	return s
}

// sent records the seq of an own Send or GroupCreate.
func (m *msgClient) sent(conv string, seq int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seqs(conv).add(seq)
}

func (m *msgClient) isOnline() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.online
}

func (m *msgClient) firstSynced() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.firstDone
}

// groupConv is the client's group, "" until known.
func (m *msgClient) groupConv() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.group
}

func (m *msgClient) setGroup(conv string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.group = conv
}

// endTarget sets the end check's target from the index after the final
// sync and returns the conversations still missing seqs.
func (m *msgClient) endTarget(convs []sdk.Conv) (behind []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.target = map[string]target{}
	for _, c := range convs {
		if !c.Active() {
			continue
		}
		t := target{lo: max(m.base[c.ID], c.Join-1), last: c.Last}
		m.target[c.ID] = t
		if m.missingIn(c.ID, t) > 0 {
			behind = append(behind, c.ID)
		}
	}
	return behind
}

// missing counts the conversations and seqs not yet delivered or sent
// against the end target.
func (m *msgClient) missing() (convs, msgs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, t := range m.target {
		if n := m.missingIn(id, t); n > 0 {
			convs++
			msgs += n
		}
	}
	return convs, msgs
}

// missingIn holds mu.
func (m *msgClient) missingIn(conv string, t target) int64 {
	var have int64
	if s := m.convs[conv]; s != nil {
		have = s.count(t.lo+1, t.last)
	}
	return max(t.last-t.lo-have, 0)
}

// seqSet holds seqs above lo, as bits.
type seqSet struct {
	lo   int64
	bits []uint64
}

// add adds seq; seq <= lo is ignored.
func (s *seqSet) add(seq int64) {
	if seq <= s.lo {
		return
	}
	i := seq - s.lo - 1
	for int64(len(s.bits)) <= i/64 {
		s.bits = append(s.bits, 0)
	}
	s.bits[i/64] |= 1 << (i % 64)
}

// count is the number of members in [from, to].
func (s *seqSet) count(from, to int64) int64 {
	from = max(from, s.lo+1)
	to = min(to, s.lo+int64(len(s.bits))*64)
	var n int64
	for seq := from; seq <= to; {
		i := seq - s.lo - 1
		w := s.bits[i/64] >> (i % 64)
		if span := to - seq + 1; span < 64-i%64 {
			w &= 1<<span - 1
		}
		n += int64(bits.OnesCount64(w))
		seq += 64 - i%64
	}
	return n
}
