package loadgen

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/sdk"
)

// AppID and the mobile platform are the slot every loadgen client logs in on.
const AppID = "im"

// connsPerSource is the default number of connections per (source,
// gateway) pair, sized for one gateway less than the stack has: after /kill
// its clients log in again on the others. 5,000 is ~18% of the 28,232-port
// ephemeral range (#69): at 20,000 (71%) connect() spent loadgen's ramp in
// the kernel's source-port search and 600k topped out near 505k (Tier 2
// runs 14-16); at 5,000, 600k logged in in 121s (run 17).
const connsPerSource = 5_000

// Config configures a run.
type Config struct {
	Mode       string        // "light" or "sdk" (choice #80), or a flood mode: ModeGarbage, ModeSlowHandshake, ModeSlowAuth
	Clients    int           // client i logs in as uid <UIDPrefix>-<i>; ModeGarbage: attempts in flight at most
	Rate       float64       // clients started per second; ModeGarbage: attempts per second
	SourceNet  int           // source addresses 127.0.SourceNet.2…, so instances keep apart (Plan 6b3a)
	SourceCIDR string        // source addresses from this network instead (SourcesFrom; Tier 3, Plan 6d1)
	UIDPrefix  string        // distinct per loadgen run, so runs never replace each other's sessions
	UIDOffset  int           // client i logs in as <UIDPrefix>-<UIDOffset+i>: an instance takes over another's sessions (Tier 3 Kicks, Plan 6d2)
	Sources    int           // source addresses; 0: one per 5,000 connections per gateway, with one gateway gone or Down; flood modes: all 253
	Down       []string      // gateway ids out of the balancer from the start, until POST /up (b_stress, #93)
	Precompute bool          // sdk: prepare each logged-in client's next handshake until the first mark (#106)
	PingEvery  time.Duration // light: the Ping interval (cmd/loadgen: 150s, the gateway's default heartbeat)
	Timeout    time.Duration // light: dial + handshake + Login; flood modes: dial, and then the wait for the close (cmd/loadgen: 10s)
	Attempts   int           // light: attempts before a client gives up; 0: lightAttempts (cmd/loadgen: 10)
	SendEvery  time.Duration // sdk: each client sends one message every SendEvery after its first sync; 0: no messaging (plan 6c)
	One2One    float64       // the share of sends that are one-to-one, 0..1
	GroupSize  int           // clients per group block, 2..500
	BodyBytes  int           // message body bytes, 1..6144
	windows    sdk.Windows   // tests only: the SDK's built-in reconnect windows
}

// Stats is the run's state now: GET /stats and the final result.
type Stats struct {
	Mode       string           `json:"mode"`
	Clients    int              `json:"clients"`
	Sources    int              `json:"sources"`
	Started    int64            `json:"started"`
	RampDone   bool             `json:"ramp_done"`
	ElapsedS   float64          `json:"elapsed_s"`
	Precompute *PrecomputeStats `json:"precompute,omitempty"`
	Flood      *FloodStats      `json:"flood,omitempty"`     // flood modes only
	Messaging  *MsgStats        `json:"messaging,omitempty"` // nil without messaging
	// BalancerOpen is the balancer's open connections per gateway, the
	// count least connections picks by (#133: the funnel).
	BalancerOpen map[string]int `json:"balancer_open"`
	// GhostsOpen is the sockets POST /ghost keeps that no gateway closed
	// yet; GhostsClosed the ones closed, per gateway, by a Kick or silently
	// (the heartbeat sweep); GhostsUnkept the ones the keeper could not take,
	// closed by loadgen at once.
	GhostsOpen   int64                  `json:"ghosts_open"`
	GhostsClosed map[string]GhostCloses `json:"ghosts_closed"`
	GhostsUnkept int64                  `json:"ghosts_unkept"`
	Counts
}

// Runner runs one load: Run starts the clients at Rate and holds them.
type Runner struct {
	cfg      Config
	env      Env
	rec      *Recorder
	bal      *Balancer
	pinger   pingers
	pre      *precomputer // nil without Precompute
	flood    *floodRec    // nil unless a flood mode
	msgs     *msgRun      // nil without messaging
	begin    atomic.Int64 // unix ns Run started, 0: not yet
	started  atomic.Int64
	rampDone atomic.Bool
	ramped   chan struct{} // closed when every client has started

	mu    sync.Mutex
	stops []func()     // one per started client
	sdks  []*sdkClient // sdk mode: every started client (Reset, NetworkChange, Ghost)

	ghosts *ghosts // the sockets Ghost keeps
}

// New checks cfg and prepares a run against env's gateways.
func New(cfg Config, env Env) (*Runner, error) {
	switch {
	case cfg.Mode != "light" && cfg.Mode != "sdk" && !floodMode(cfg.Mode):
		return nil, fmt.Errorf("loadgen: mode %q, want light, sdk, %s, %s or %s", cfg.Mode, ModeGarbage, ModeSlowHandshake, ModeSlowAuth)
	case cfg.Clients < 1 || cfg.Rate <= 0:
		return nil, errors.New("loadgen: Clients and Rate must be positive")
	case cfg.Precompute && cfg.Mode != "sdk":
		return nil, errors.New("loadgen: precompute needs sdk mode")
	case cfg.UIDPrefix == "":
		return nil, errors.New("loadgen: UIDPrefix is required")
	case cfg.Mode == "light" && (cfg.PingEvery <= 0 || cfg.Timeout <= 0):
		return nil, errors.New("loadgen: light mode needs PingEvery and Timeout")
	case floodMode(cfg.Mode) && cfg.Timeout <= 0:
		return nil, errors.New("loadgen: flood modes need Timeout")
	case cfg.Attempts < 0:
		return nil, errors.New("loadgen: Attempts must not be negative")
	case cfg.UIDOffset < 0:
		return nil, errors.New("loadgen: UIDOffset must not be negative")
	case cfg.SourceNet < 0 || cfg.SourceNet > 255:
		return nil, fmt.Errorf("loadgen: source net %d, want 0–255", cfg.SourceNet)
	case cfg.SourceCIDR != "" && cfg.SourceNet != 0:
		return nil, errors.New("loadgen: a source CIDR or a source net, not both")
	}
	if cfg.SendEvery != 0 {
		switch {
		case cfg.SendEvery < 0:
			return nil, errors.New("loadgen: send-every must not be negative")
		case cfg.Mode != "sdk":
			return nil, errors.New("loadgen: send-every needs sdk mode")
		case cfg.Clients < 2:
			return nil, errors.New("loadgen: messaging needs at least 2 clients")
		case cfg.One2One < 0 || cfg.One2One > 1:
			return nil, fmt.Errorf("loadgen: one2one %v, want 0–1", cfg.One2One)
		case cfg.GroupSize < 2 || cfg.GroupSize > 500:
			return nil, fmt.Errorf("loadgen: group size %d, want 2–500", cfg.GroupSize)
		case cfg.BodyBytes < 1 || cfg.BodyBytes > 6144:
			return nil, fmt.Errorf("loadgen: body bytes %d, want 1–6144", cfg.BodyBytes)
		}
	}
	if cfg.Attempts == 0 {
		cfg.Attempts = lightAttempts
	}
	var down []int
	for _, id := range cfg.Down {
		gw := env.Gateway(id)
		if gw < 0 {
			return nil, fmt.Errorf("loadgen: down: no gateway %q", id)
		}
		if !slices.Contains(down, gw) { // a repeated id is one gateway
			down = append(down, gw)
		}
	}
	if len(down) >= len(env.GatewayAddrs) {
		return nil, errors.New("loadgen: down: every gateway")
	}
	if cfg.Sources == 0 && floodMode(cfg.Mode) {
		cfg.Sources = maxSources // "garbage handshakes from many sources" (spec: Load tests)
	}
	if cfg.Sources == 0 {
		// Sized for the busiest gateway: one gateway gone, or every client on
		// the gateways up at the start.
		gws := min(max(1, len(env.GatewayAddrs)-1), len(env.GatewayAddrs)-len(down))
		perGW := (cfg.Clients + gws - 1) / gws
		cfg.Sources = min(maxSources, (perGW+connsPerSource-1)/connsPerSource)
	}
	srcs, err := SourcesIn(cfg.SourceNet, cfg.Sources)
	if cfg.SourceCIDR != "" {
		srcs, err = SourcesFrom(cfg.SourceCIDR, cfg.Sources)
	}
	if err != nil {
		return nil, err
	}
	bal := newBalancer(env.GatewayAddrs, srcs)
	for _, gw := range down {
		bal.SetDown(gw)
	}
	r := &Runner{cfg: cfg, env: env, rec: NewRecorder(cfg.Clients, env.GatewayIDs), bal: bal, ramped: make(chan struct{}),
		ghosts: newGhosts(len(env.GatewayIDs))}
	if cfg.Mode == "light" {
		r.pinger = newPingers(runtime.GOMAXPROCS(0), cfg.PingEvery, r.rec)
	}
	if cfg.Precompute {
		r.pre = newPrecomputer(r, cfg.Clients, runtime.GOMAXPROCS(0)/2)
	}
	if floodMode(cfg.Mode) {
		r.flood = newFloodRec()
	}
	if cfg.SendEvery != 0 {
		r.msgs = &msgRun{rec: newMsgRec(), body: bytes.Repeat([]byte("x"), cfg.BodyBytes), stop: make(chan struct{})}
	}
	return r, nil
}

// Recorder is the run's recorder.
func (r *Runner) Recorder() *Recorder { return r.rec }

// token signs a token for client i, as the account service would.
func (r *Runner) token(i int) (string, error) {
	now := time.Now().UnixMilli()
	return auth.Sign(r.env.JWTKey, auth.Claims{UID: r.uid(i), AppID: AppID, Platform: "mobile",
		IatMs: now - 1000, ExpMs: now + 24*3_600_000})
}

func (r *Runner) uid(i int) string { return r.cfg.UIDPrefix + "-" + strconv.Itoa(r.cfg.UIDOffset+i) }

// Run starts client i at begin + i/Rate, then holds them until ctx ends,
// and returns once every client is stopped. ModeGarbage has no ramp: its
// attempts run at Rate until ctx ends.
func (r *Runner) Run(ctx context.Context) {
	begin := time.Now()
	r.begin.Store(begin.UnixNano())
	if r.msgs != nil {
		r.msgs.ctx = ctx // the senders end with the run
	}
	var wg sync.WaitGroup
	if r.pinger != nil {
		wg.Go(func() { r.pinger.run(ctx) })
	}
	if r.pre != nil {
		for range r.pre.workers {
			wg.Go(func() { r.pre.run(ctx) })
		}
	}
	if r.cfg.Mode == ModeGarbage {
		r.rampDone.Store(true)
		close(r.ramped)
		r.garbage(ctx, &wg)
		wg.Wait()
		return
	}
	for i := 0; i < r.cfg.Clients && ctx.Err() == nil; i++ {
		due := begin.Add(time.Duration(float64(i) / r.cfg.Rate * float64(time.Second)))
		if d := time.Until(due); d > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(d):
			}
			if ctx.Err() != nil {
				break
			}
		}
		r.start(ctx, &wg, i)
		r.started.Add(1)
	}
	r.rampDone.Store(ctx.Err() == nil)
	close(r.ramped)
	<-ctx.Done()
	r.mu.Lock()
	stops := r.stops
	r.mu.Unlock()
	// Stop in parallel: an SDK Close waits for its run loop.
	work := make(chan func())
	var sw sync.WaitGroup
	for range 64 {
		sw.Go(func() {
			for f := range work {
				f()
			}
		})
	}
	for _, f := range stops {
		work <- f
	}
	close(work)
	sw.Wait()
	wg.Wait()
	r.ghosts.stop()
}

func (r *Runner) start(ctx context.Context, wg *sync.WaitGroup, i int) {
	var stop func()
	switch {
	case floodMode(r.cfg.Mode): // a slow client; ctx's end closes its connection
		wg.Go(func() { r.slow(ctx) })
		return
	case r.cfg.Mode == "light":
		lc := &lightConn{i: i}
		stop = lc.stop
		wg.Go(func() { r.light(ctx, lc) })
	default:
		sc, err := r.newSDK(i)
		if err != nil {
			r.rec.Failed("sdk")
			return
		}
		stop = sc.c.Close
		sc.c.Connect()
		r.mu.Lock()
		r.sdks = append(r.sdks, sc)
		r.mu.Unlock()
	}
	r.mu.Lock()
	r.stops = append(r.stops, stop)
	r.mu.Unlock()
}

// ErrKillAfterMark is a SIGKILL that failed after its mark was taken: the
// process ended between Kill's check and the signal. The mark stands.
var ErrKillAfterMark = errors.New("loadgen: SIGKILL failed after the mark")

// ErrFloodNoMarks refuses /mark and /kill on a flood instance: it has no
// population, so a /kill sent through it would kill a gateway with no mark
// where the clients are (P6b3aI-5). /kill then sends no signal.
var ErrFloodNoMarks = errors.New("loadgen: a flood mode takes no marks")

// Kill is POST /kill: the clients logged in on gateway gw become mark
// name's population, gw leaves the balancer, and pid gets SIGKILL. The mark
// is taken just before the signal is sent: T_death, the moment loadgen
// issues SIGKILL (R4M-17). A pid that is gone or a mark name already taken
// changes nothing: no mark, no gateway leaves the balancer and no signal is
// sent. A dial that picks gw between the mark and SetDown is not logged in
// at the mark, so it is not in the population.
func (r *Runner) Kill(gw, pid int, name string) (int, error) {
	if pid <= 0 {
		return 0, fmt.Errorf("loadgen: pid %d", pid)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return 0, fmt.Errorf("loadgen: pid %d: %w", pid, err)
	}
	n, err := r.Mark(gw, name, true)
	if err != nil {
		return 0, err
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		return n, fmt.Errorf("%w: pid %d: %v", ErrKillAfterMark, pid, err)
	}
	return n, nil
}

// Mark is POST /mark: a named instant on gateway gw (-1: every gateway),
// e.g. b2's DROP; down also takes gw out of the balancer, as an LB's
// health check would, once the mark is taken.
func (r *Runner) Mark(gw int, name string, down bool) (int, error) {
	if r.flood != nil {
		return 0, ErrFloodNoMarks
	}
	if r.pre != nil {
		// The storm's CPU is the storm's (#106). Stopped before the mark, and
		// not undone if the mark fails: rec.Mark fails only on a name already
		// taken, so an earlier mark has stopped it already.
		r.pre.stopped.Store(true)
	}
	n, err := r.rec.Mark(name, gw, time.Now())
	if err == nil && down && gw >= 0 {
		r.bal.SetDown(gw)
	}
	return n, err
}

// ErrNotSDK refuses /reset, /network-change and /ghost outside sdk mode:
// only SDK clients follow the spec's reconnect rules (#134). Nothing changes.
var ErrNotSDK = errors.New("loadgen: /reset, /network-change and /ghost need sdk mode")

// Reset is POST /reset (P6a2bI-2, #134): mark name on every gateway, its
// population every client logged in now, then close every SDK client's
// newest connection with SO_LINGER 0, so each gateway gets an RST and each
// client loses its connection at once, as when an LB resets every flow
// (the spec's whole-population reconnect, "RST from loadgen in one
// instant"). took is how long the closes took after the mark. A taken mark
// name closes nothing.
func (r *Runner) Reset(name string) (n int, took time.Duration, err error) {
	if r.cfg.Mode != "sdk" {
		return 0, 0, ErrNotSDK
	}
	if n, err = r.Mark(-1, name, false); err != nil {
		return 0, 0, err
	}
	begin := time.Now()
	r.eachSDK(func(sc *sdkClient) {
		if c := sc.conn.Load(); c != nil {
			c.abort()
		}
	})
	return n, time.Since(begin), nil
}

// NetworkChange is POST /network-change (P6a2bI-2): every SDK client gets
// sdk.Client.NetworkChanged, as when a city's network recovers. A client
// in its 0–20s storm wait then attempts within the 0–1s local window; one
// online, or in a wait the server set, keeps it (spec: Precedence). n is
// the clients told, took how long that took.
func (r *Runner) NetworkChange() (n int, took time.Duration, err error) {
	if r.cfg.Mode != "sdk" {
		return 0, 0, ErrNotSDK
	}
	begin := time.Now()
	var told atomic.Int64
	r.eachSDK(func(sc *sdkClient) {
		sc.c.NetworkChanged()
		told.Add(1)
	})
	return int(told.Load()), time.Since(begin), nil
}

// eachSDK runs f on every started SDK client, 64 at a time: a call into a
// client waits for its run loop.
func (r *Runner) eachSDK(f func(*sdkClient)) {
	r.mu.Lock()
	scs := r.sdks
	r.mu.Unlock()
	work := make(chan *sdkClient)
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			for sc := range work {
				f(sc)
			}
		})
	}
	for _, sc := range scs {
		work <- sc
	}
	close(work)
	wg.Wait()
}

// Up is POST /up: gateway gw is back in the balancer. It is not refused for
// a gateway that /kill or /mark&down=1 took out (#99): a scenario that
// restarts one needs it. The caller sends it only once gw listens again:
// before that, new dials go to a dead address, fail and back off.
func (r *Runner) Up(gw int) { r.bal.SetUp(gw) }

// Stats is the run's state now.
func (r *Runner) Stats() Stats {
	s := Stats{Mode: r.cfg.Mode, Clients: r.cfg.Clients, Sources: r.cfg.Sources, Started: r.started.Load(),
		RampDone: r.rampDone.Load(), BalancerOpen: map[string]int{}, GhostsOpen: r.ghosts.open.Load(), GhostsUnkept: r.ghosts.unkept.Load(),
		GhostsClosed: map[string]GhostCloses{}, Counts: r.rec.Counts()}
	for i, n := range r.bal.Open() {
		s.BalancerOpen[r.env.GatewayIDs[i]] = n
		s.GhostsClosed[r.env.GatewayIDs[i]] = GhostCloses{Kick: r.ghosts.kick[i].Load(), Silent: r.ghosts.silent[i].Load()}
	}
	if b := r.begin.Load(); b != 0 {
		s.ElapsedS = time.Since(time.Unix(0, b)).Seconds()
	}
	if r.pre != nil {
		s.Precompute = r.pre.stats()
	}
	if r.flood != nil {
		s.Flood = r.flood.stats()
	}
	if r.msgs != nil {
		m := r.msgs.rec.stats()
		s.Messaging = &m
	}
	return s
}
