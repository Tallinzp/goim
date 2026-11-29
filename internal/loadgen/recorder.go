package loadgen

import (
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"
)

// Recorder keeps per-client times and the run's counters (choice #83). Every
// method takes one mutex. Logins arrive at most at the login rate (20k/s)
// and Pongs at clients ÷ PingEvery (60k/s at 600k every 10s), both well
// below what a mutex serves; callers pass the times in, so a wait for the
// lock never shows in a sample (P6a2aI-4).
type Recorder struct {
	mu             sync.Mutex
	ids            []string
	clients        []clientState
	online         []int
	logins         int64
	login          *hist
	lost           map[string]int64
	failed         map[string]int64
	backoff        map[string]int64 // waits by kind
	backoffClients int64
	since          BackoffCount // since the latest mark (P6b2a-stressI-1)
	lag            *hist        // attempt lag since the latest mark, ms (#107)
	reply          *hist        // reply lag since the latest mark, ms (#107)
	connect        *hist        // connect lag since the latest mark, ms (#107, diagnostic run)
	send           *hist        // send lag since the latest mark, ms (#107, run 25)
	storm          StormCount   // since the latest mark; the lags filled by Counts
	pongs          int64
	missing        int64
	gapMax         time.Duration
	lagMax         time.Duration
	sendMax        time.Duration
	sendTimeouts   int64
	pongRTT        *hist
	marks          []*mark // by index
	byName         map[string]*mark
	loginLog       *LoginLogs // light mode's sequences (#139), made by the first LoginLog
}

// clientState: gw is the gateway it is logged in on (-1: none); mark and
// pos place it in its latest mark (-1: none); backoff: it has reached backoff;
// backoffMarks: the mark count + 1 when it was last counted in
// Recorder.since (0: never).
type clientState struct {
	gw, mark, pos int32
	backoffMarks  int32
	backoff       bool
}

// mark is a named instant and the clients logged in on its gateway then
// (the population of an SLO), with when each lost its connection and
// logged in again after it (0: not yet). reassigned counts members a later
// mark took over before they were back.
type mark struct {
	gw         int
	at         int64
	members    []int32
	lost, back []int64
	reassigned int
}

// NewRecorder records clients 0..n-1 over gateways ids.
func NewRecorder(n int, ids []string) *Recorder {
	r := &Recorder{ids: ids, clients: make([]clientState, n), online: make([]int, len(ids)),
		login: newHist(), pongRTT: newHist(), lost: map[string]int64{}, failed: map[string]int64{}, backoff: map[string]int64{},
		since: BackoffCount{Waits: map[string]int64{}}, lag: newHist(), reply: newHist(), connect: newHist(), send: newHist(), byName: map[string]*mark{}}
	for i := range r.clients {
		r.clients[i] = clientState{gw: -1, mark: -1}
	}
	return r
}

func (r *Recorder) markOf(c clientState) *mark {
	if c.mark < 0 {
		return nil
	}
	return r.marks[c.mark]
}

// Online: client i logged in on gateway gw; its attempt started at start.
func (r *Recorder) Online(i, gw int, start, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := &r.clients[i]
	if c.gw >= 0 {
		r.online[c.gw]--
	}
	c.gw = int32(gw)
	r.online[gw]++
	r.logins++
	r.login.add(now.Sub(start).Milliseconds())
	if m := r.markOf(*c); m != nil && m.back[c.pos] == 0 && m.lost[c.pos] != 0 {
		m.back[c.pos] = now.UnixMilli()
	}
}

// Lost: client i's logged-in connection ended, for why (an sdk.EndKind name,
// or what the light client saw).
func (r *Recorder) Lost(i int, why string, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := &r.clients[i]
	if c.gw < 0 {
		return
	}
	r.online[c.gw]--
	c.gw = -1
	r.lost[why]++
	if m := r.markOf(*c); m != nil && m.lost[c.pos] == 0 {
		m.lost[c.pos] = now.UnixMilli()
	}
}

// LoginLogs is each client's latest sequence of login attempts, by client
// index (GET /logins, #139): its first attempt's start (ms), when it logged
// in (ms; 0: it gave up), and its attempts. A client with no sequence ended
// yet is 0 in all three. Light mode only: a Tier 2 scenario reads it per
// Redis shard (Plan 6c2b).
type LoginLogs struct {
	FirstMs  []int64 `json:"first_ms"`
	EndMs    []int64 `json:"end_ms"`
	Attempts []int32 `json:"attempts"`
}

// LoginLog: client i's sequence of attempts started at first and logged in
// at end after attempts (end zero: it gave up). It replaces the client's
// earlier sequence.
func (r *Recorder) LoginLog(i int, first, end time.Time, attempts int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loginLog == nil {
		n := len(r.clients)
		r.loginLog = &LoginLogs{FirstMs: make([]int64, n), EndMs: make([]int64, n), Attempts: make([]int32, n)}
	}
	r.loginLog.FirstMs[i], r.loginLog.EndMs[i], r.loginLog.Attempts[i] = first.UnixMilli(), 0, int32(attempts)
	if !end.IsZero() {
		r.loginLog.EndMs[i] = end.UnixMilli()
	}
}

// Logins is a copy of the login log, zeros for every client before the
// first LoginLog.
func (r *Recorder) Logins() LoginLogs {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loginLog == nil {
		n := len(r.clients)
		return LoginLogs{FirstMs: make([]int64, n), EndMs: make([]int64, n), Attempts: make([]int32, n)}
	}
	return LoginLogs{FirstMs: slices.Clone(r.loginLog.FirstMs), EndMs: slices.Clone(r.loginLog.EndMs), Attempts: slices.Clone(r.loginLog.Attempts)}
}

// Gateways is the gateway index each client is logged in on now, -1 for
// none (GET /clients, Plan 6b3c review O4).
func (r *Recorder) Gateways() []int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	gw := make([]int32, len(r.clients))
	for i, c := range r.clients {
		gw[i] = c.gw
	}
	return gw
}

// Failed: an attempt ended before logging in, for why.
func (r *Recorder) Failed(why string) {
	r.mu.Lock()
	r.failed[why]++
	r.mu.Unlock()
}

// Backoff: client i's next attempt waits by exponential backoff, of kind
// (an sdk.WaitKind name: backoff or failure; P6a2bI-2).
func (r *Recorder) Backoff(i int, kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.backoff[kind]++
	r.since.Waits[kind]++
	c := &r.clients[i]
	if !c.backoff {
		c.backoff = true
		r.backoffClients++
	}
	if e := int32(len(r.marks)) + 1; c.backoffMarks != e {
		c.backoffMarks = e
		r.since.Clients++
	}
}

// AttemptLag: an attempt started lag after its wait's end (#107). A
// negative lag counts as 0.
func (r *Recorder) AttemptLag(lag time.Duration) {
	r.mu.Lock()
	r.lag.add(max(lag, 0).Milliseconds())
	r.mu.Unlock()
}

// ReplyLag: a client wrote its Login frame lag after reading the server's
// handshake reply (#107). A negative lag, from a wall-clock step, counts as 0.
func (r *Recorder) ReplyLag(lag time.Duration) {
	r.mu.Lock()
	r.reply.add(max(lag, 0).Milliseconds())
	r.mu.Unlock()
}

// ConnectLag: a client's dial returned lag after it called connect: the
// TCP handshake and loadgen's wait to run the dialing goroutine again. A
// survivor's handshake timer starts inside it, at the accept, so it is the
// part of a late frame SendLag misses (#107, the b_stress diagnostic run).
func (r *Recorder) ConnectLag(lag time.Duration) {
	r.mu.Lock()
	r.connect.add(max(lag, 0).Milliseconds())
	r.mu.Unlock()
}

// SendLag: a client wrote its handshake frame lag after its dial returned:
// making or taking the frame, on loadgen's CPU (#107, run 25).
func (r *Recorder) SendLag(lag time.Duration) {
	r.mu.Lock()
	r.send.add(max(lag, 0).Milliseconds())
	r.mu.Unlock()
}

// Where an attempt's first handshake message came from (#106, #109).
const (
	HandshakePrecomputed = "precomputed" // made ahead of time, before the first mark
	HandshakeInline      = "inline"      // made when it dialed
	HandshakeReused      = "reused"      // the last attempt's, which no reply answered
)

// Handshake counts an attempt's first handshake message by where it came
// from: HandshakePrecomputed, HandshakeInline or HandshakeReused.
func (r *Recorder) Handshake(how string) {
	r.mu.Lock()
	switch how {
	case HandshakePrecomputed:
		r.storm.HandshakesPrecomputed++
	case HandshakeReused:
		r.storm.HandshakesReused++
	default:
		r.storm.HandshakesInline++
	}
	r.mu.Unlock()
}

// Wait: an SDK client's next attempt waits, of kind (an sdk.WaitKind
// name), counted since the latest mark: after /network-change the storm
// waits it cut show as local ones (Plan 6b3c).
func (r *Recorder) Wait(kind string) {
	r.mu.Lock()
	if r.storm.Waits == nil {
		r.storm.Waits = map[string]int64{}
	}
	r.storm.Waits[kind]++
	r.mu.Unlock()
}

// Pong: a Ping was answered after rtt.
func (r *Recorder) Pong(rtt time.Duration) {
	r.mu.Lock()
	r.pongs++
	r.pongRTT.add(rtt.Milliseconds())
	r.mu.Unlock()
}

// PingVisit is what one pinger visit saw: how late it started, its longest
// gap between a client's Pings, its slowest Send, the Pings sent while the
// last was unanswered, and the Sends past their deadline (their clients
// closed).
type PingVisit struct {
	Lag, Gap, Send        time.Duration
	Missing, SendTimeouts int64
}

// PingVisit adds one visit: counts add up, the maxima are kept.
func (r *Recorder) PingVisit(v PingVisit) {
	r.mu.Lock()
	r.lagMax = max(r.lagMax, v.Lag)
	r.gapMax = max(r.gapMax, v.Gap)
	r.sendMax = max(r.sendMax, v.Send)
	r.missing += v.Missing
	r.sendTimeouts += v.SendTimeouts
	r.mu.Unlock()
}

// Mark records instant now as name, with the clients logged in on gateway
// gw (-1: on any gateway) as its population, and returns its size. A client
// belongs to its latest mark only. Names are unique. gw -1 is only for an
// event that ends every client's connection: a member that never loses it
// is never back and fails the SLO (P6a2aI-2).
func (r *Recorder) Mark(name string, gw int, now time.Time) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.byName[name]; dup {
		return 0, fmt.Errorf("loadgen: mark %q exists", name)
	}
	idx, m := int32(len(r.marks)), &mark{gw: gw, at: now.UnixMilli()}
	for i := range r.clients {
		c := &r.clients[i]
		if c.gw >= 0 && (gw < 0 || int(c.gw) == gw) {
			if old := r.markOf(*c); old != nil && old.back[c.pos] == 0 {
				old.reassigned++
			}
			c.mark, c.pos = idx, int32(len(m.members))
			m.members = append(m.members, int32(i))
		}
	}
	m.lost, m.back = make([]int64, len(m.members)), make([]int64, len(m.members))
	r.marks = append(r.marks, m)
	r.byName[name] = m
	r.since = BackoffCount{Mark: name, Waits: map[string]int64{}}
	r.lag, r.reply, r.connect, r.send, r.storm = newHist(), newHist(), newHist(), newHist(), StormCount{Mark: name}
	return len(m.members), nil
}

// SLO is the storm distribution after a mark (spec: Load tests; loadgen
// computes it directly). From the mark: b1's "logged in again within 30s of
// T_death". From detection: b2's "within 30s of the client detecting the
// loss". A member that never logged in again fails both, and so does one a
// later mark took over before it was back (Reassigned: the later mark's
// SLO has it).
type SLO struct {
	Mark              string `json:"mark"`
	Gateway           string `json:"gateway"`
	AtMs              int64  `json:"at_ms"`
	WithinMs          int64  `json:"within_ms"`
	Population        int    `json:"population"`
	Lost              int    `json:"lost"`
	Back              int    `json:"back"`
	Reassigned        int    `json:"reassigned"`
	FromMark          Dist   `json:"from_mark"`
	Detection         Dist   `json:"detection"`
	FromDetection     Dist   `json:"from_detection"`
	LostFromDetection Dist   `json:"lost_from_detection"` // FromDetection over the Lost members only (Tier 3 restart steps, Plan 6d2)
	PassFromMark      bool   `json:"pass_from_mark"`
	PassFromDetection bool   `json:"pass_from_detection"`
}

// SLO computes mark name's distributions; pass means p99 ≤ within.
func (r *Recorder) SLO(name string, within time.Duration) (SLO, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.byName[name]
	if !ok {
		return SLO{}, fmt.Errorf("loadgen: no mark %q", name)
	}
	s := SLO{Mark: name, Gateway: "all", AtMs: m.at, WithinMs: within.Milliseconds(), Population: len(m.members), Reassigned: m.reassigned}
	if m.gw >= 0 {
		s.Gateway = r.ids[m.gw]
	}
	fromMark, detect, fromDetect := newHist(), newHist(), newHist()
	for k := range m.members {
		if m.lost[k] != 0 {
			s.Lost++
			detect.add(m.lost[k] - m.at)
		}
		if m.back[k] != 0 {
			s.Back++
			fromMark.add(m.back[k] - m.at)
			fromDetect.add(m.back[k] - m.lost[k])
		}
	}
	n := int64(len(m.members))
	s.FromMark, s.Detection, s.FromDetection = fromMark.dist(n), detect.dist(n), fromDetect.dist(n)
	s.LostFromDetection = fromDetect.dist(int64(s.Lost))
	s.PassFromMark = n > 0 && s.FromMark.Within(s.WithinMs)
	s.PassFromDetection = n > 0 && s.FromDetection.Within(s.WithinMs)
	return s, nil
}

// Marks are the names of every mark.
func (r *Recorder) Marks() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.byName))
	for n := range r.byName {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Counts are the run's counters now.
type Counts struct {
	Online           int              `json:"online"`
	OnlineByGateway  map[string]int   `json:"online_by_gateway"`
	Logins           int64            `json:"logins"`
	Lost             map[string]int64 `json:"lost"`
	Failed           map[string]int64 `json:"failed"`
	BackoffClients   int64            `json:"backoff_clients"` // clients that reached backoff, each once
	BackoffWaits     map[string]int64 `json:"backoff_waits"`   // backoff waits by kind
	BackoffSinceMark BackoffCount     `json:"backoff_since_mark"`
	StormSinceMark   StormCount       `json:"storm_since_mark"`
	LoginLatency     Dist             `json:"login_latency"`
	Pongs            int64            `json:"pongs"`
	PongMissing      int64            `json:"pong_missing"`
	PingGapMaxMs     int64            `json:"ping_gap_max_ms"`
	PingTickLagMaxMs int64            `json:"ping_tick_lag_max_ms"` // a slot pinged late by the pinger itself
	PingSendMaxMs    int64            `json:"ping_send_max_ms"`     // the slowest Ping Send
	PingSendTimeouts int64            `json:"ping_send_timeouts"`   // Sends past the deadline, their clients closed
	PongRTT          Dist             `json:"pong_rtt"`
}

// BackoffCount is the backoff since mark Mark ("": the run's start, before
// any mark): each client once, every wait by kind. A storm's own count, apart
// from the clients that backed off in the ramp before it (P6b2a-stressI-1).
type BackoffCount struct {
	Mark    string           `json:"mark"`
	Clients int64            `json:"clients"`
	Waits   map[string]int64 `json:"waits"`
}

// StormCount is the attempts since mark Mark ("": the run's start): how late
// each started after its wait's end (AttemptLag, ms; an attempt with no wait,
// such as the first, is not in it), how long each dial took from connect to
// its return (ConnectLag, ms), from its return to the handshake frame
// (SendLag, ms), how long each handshake took from the
// server's reply to the Login frame (ReplyLag, ms), and where its first
// message came from: made ahead of time, when it dialed, or the last attempt's
// again (#106, #107, #109); and every SDK wait by kind (Plan 6b3c).
type StormCount struct {
	Mark                  string           `json:"mark"`
	AttemptLag            Dist             `json:"attempt_lag"`
	ConnectLag            Dist             `json:"connect_lag"`
	SendLag               Dist             `json:"send_lag"`
	ReplyLag              Dist             `json:"reply_lag"`
	HandshakesPrecomputed int64            `json:"handshakes_precomputed"`
	HandshakesInline      int64            `json:"handshakes_inline"`
	HandshakesReused      int64            `json:"handshakes_reused"`
	Waits                 map[string]int64 `json:"waits"`
}

// Counts returns a snapshot of the counters.
func (r *Recorder) Counts() Counts {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := Counts{OnlineByGateway: map[string]int{}, Logins: r.logins, Lost: map[string]int64{}, Failed: map[string]int64{},
		BackoffClients: r.backoffClients, BackoffWaits: map[string]int64{},
		BackoffSinceMark: BackoffCount{Mark: r.since.Mark, Clients: r.since.Clients, Waits: map[string]int64{}},
		StormSinceMark:   r.storm,
		LoginLatency:     r.login.dist(r.login.n), Pongs: r.pongs, PongMissing: r.missing, PingGapMaxMs: r.gapMax.Milliseconds(),
		PingTickLagMaxMs: r.lagMax.Milliseconds(), PingSendMaxMs: r.sendMax.Milliseconds(),
		PingSendTimeouts: r.sendTimeouts, PongRTT: r.pongRTT.dist(r.pongRTT.n)}
	for i, n := range r.online {
		c.Online += n
		c.OnlineByGateway[r.ids[i]] = n
	}
	for k, v := range r.lost {
		c.Lost[k] = v
	}
	for k, v := range r.failed {
		c.Failed[k] = v
	}
	for k, v := range r.backoff {
		c.BackoffWaits[k] = v
	}
	for k, v := range r.since.Waits {
		c.BackoffSinceMark.Waits[k] = v
	}
	c.StormSinceMark.AttemptLag = r.lag.dist(r.lag.n)
	c.StormSinceMark.ReplyLag = r.reply.dist(r.reply.n)
	c.StormSinceMark.ConnectLag = r.connect.dist(r.connect.n)
	c.StormSinceMark.SendLag = r.send.dist(r.send.n)
	c.StormSinceMark.Waits = map[string]int64{}
	for k, v := range r.storm.Waits {
		c.StormSinceMark.Waits[k] = v
	}
	return c
}
