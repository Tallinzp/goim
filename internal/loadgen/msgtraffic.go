package loadgen

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tallinzp/goim/internal/sdk"
)

const sendTimeout = 10 * time.Second // each Send and GroupCreate

// msgRun is a run's messaging state (plan 6c); Runner.msgs is nil without
// messaging.
type msgRun struct {
	rec   *msgRec
	body  []byte          // BodyBytes of 'x'
	ctx   context.Context // Run's, set before the first client starts
	mu    sync.Mutex      // orders sends.Add against Finish's close of stop
	stop  chan struct{}   // closed by Finish: no more ticks
	sends sync.WaitGroup  // sends (and group creates) in flight
	once  sync.Once       // Finish
}

// begin counts one send in flight; false once Finish closed stop.
func (ms *msgRun) begin() bool {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	select {
	case <-ms.stop:
		return false
	default:
	}
	ms.sends.Add(1)
	return true
}

// peerOf is client i's one-to-one peer of n (n >= 2): i^1, or i-1 when
// i^1 is n.
func peerOf(i, n int) int {
	if p := i ^ 1; p < n {
		return p
	}
	return i - 1
}

// blockOf is the group block of client i among n in blocks of size: its
// first client and its client count (the last block may be smaller).
// count < 2 means no group.
func blockOf(i, n, size int) (first, count int) {
	first = i / size * size
	return first, min(size, n-first)
}

// talk is client sc's sender, started by firstSync. The first client of a
// block of 2 or more (blockOf) creates the block's group with the others'
// uids unless it knows a group already (a restart); a failed create is
// counted (groups_failed) and not retried. Then a tick every SendEvery, the
// first at a random point in [0, SendEvery). A tick is skipped ("offline")
// when the client is not online, and ("in_flight") while its last send
// runs; else one send starts: one-to-one to peerOf (kind "one2one") with
// probability One2One, or when no group is known or its block has none;
// else to its group (kind "group"). It ends when msgRun.stop closes or ctx
// ends. A nil ctx (a test without Run) returns at once.
func (sc *sdkClient) talk() {
	r, ms := sc.r, sc.r.msgs
	if ms == nil || ms.ctx == nil {
		return
	}
	n := r.cfg.Clients
	first, count := blockOf(sc.i, n, r.cfg.GroupSize)
	if count >= 2 && sc.i == first && sc.m.groupConv() == "" {
		if !ms.begin() {
			return
		}
		uids := make([]string, 0, count-1)
		for j := first + 1; j < first+count; j++ {
			uids = append(uids, r.uid(j))
		}
		ctx, cancel := context.WithTimeout(ms.ctx, sendTimeout)
		res, err := sc.c.GroupCreate(ctx, uids)
		cancel()
		ms.rec.groupCreated(err)
		if err == nil {
			sc.m.setGroup(res.Conv)
			sc.m.sent(res.Conv, res.Seq)
		}
		ms.sends.Done()
	}
	every := r.cfg.SendEvery
	t := time.NewTimer(rand.N(every))
	defer t.Stop()
	var inFlight atomic.Bool
	for {
		select {
		case <-ms.stop:
			return
		case <-ms.ctx.Done():
			return
		case <-t.C:
		}
		t.Reset(every)
		switch {
		case !sc.m.isOnline():
			ms.rec.skip("offline")
			continue
		case inFlight.Load():
			ms.rec.skip("in_flight")
			continue
		}
		out, kind := sdk.Outgoing{Body: ms.body}, "one2one"
		if g := sc.m.groupConv(); g == "" || count < 2 || rand.Float64() < r.cfg.One2One {
			out.ToUID = r.uid(peerOf(sc.i, n))
		} else {
			out.Conv, kind = g, "group"
		}
		if !ms.begin() {
			return
		}
		inFlight.Store(true)
		go func() {
			defer ms.sends.Done()
			defer inFlight.Store(false)
			ctx, cancel := context.WithTimeout(ms.ctx, sendTimeout)
			defer cancel()
			sent, err := sc.c.Send(ctx, out) // empty Cmid: Send makes a fresh one
			if err != nil {
				ms.rec.sendFailed(failReason(err))
				return
			}
			sc.m.sent(sent.Conv, sent.Seq)
			ms.rec.sendOK(kind)
		}()
	}
}

// Finish ends the traffic and runs the end check once (later calls and a
// run without messaging return at once). Within timeout: close the ticks;
// wait for the sends in flight; wait min(2s, time left) for the notifies in
// flight; then for every started client: a client never synced, or whose
// Sync fails, is unsynced; else m.endTarget(Conversations()), and Catchup
// for each conv behind (caught_up). Then wait, polling every 200ms, until no
// checked client is missing a message or the deadline; then count the gaps.
// The result goes to MsgStats.End with Done true.
func (r *Runner) Finish(timeout time.Duration) {
	if r.msgs == nil {
		return
	}
	r.msgs.once.Do(func() { r.finish(timeout) })
}

func (r *Runner) finish(timeout time.Duration) {
	ms := r.msgs
	begin := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	ms.mu.Lock()
	close(ms.stop)
	ms.mu.Unlock()

	sent := make(chan struct{})
	go func() { ms.sends.Wait(); close(sent) }()
	select {
	case <-sent:
	case <-ctx.Done():
	}
	deadline, _ := ctx.Deadline()
	if settle := min(2*time.Second, time.Until(deadline)); settle > 0 {
		time.Sleep(settle)
	}

	var (
		mu      sync.Mutex
		e       EndCheck
		checked []*msgClient
	)
	r.eachSDK(func(sc *sdkClient) {
		ok := sc.m.firstSynced() && ctx.Err() == nil
		if ok {
			_, err := sc.c.Sync(ctx)
			ok = err == nil
		}
		var behind []string
		if ok {
			behind = sc.m.endTarget(sc.c.Conversations())
			for _, conv := range behind {
				sc.c.Catchup(conv)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		e.Clients++
		if !ok {
			e.Unsynced++
			return
		}
		e.CaughtUp += int64(len(behind))
		checked = append(checked, sc.m)
	})

	gaps := func() (convs, msgs int64) {
		for _, m := range checked {
			c, n := m.missing()
			convs += c
			msgs += n
		}
		return convs, msgs
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, n := gaps(); n == 0 || ctx.Err() != nil {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
		}
	}
	e.GapConvs, e.GapMsgs = gaps()
	e.Done = true
	e.Ms = time.Since(begin).Milliseconds()
	ms.rec.end(e)
}
