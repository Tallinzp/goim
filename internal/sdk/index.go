package sdk

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
)

// Conv is one conversation of the index, as the app sees it.
type Conv struct {
	ID                           string
	Last, Read, Join, Left, Held int64
}

// Active reports whether the user is in the conversation: Left is 0 (never
// left) or older than the last Join.
func (c Conv) Active() bool { return c.Left == 0 || c.Left < c.Join }

// Conversations returns a copy of the index, sorted by ID.
func (c *Client) Conversations() []Conv {
	var out []Conv
	c.do(func() {
		for id, s := range c.st.Index.Convs {
			out = append(out, Conv{ID: id, Last: s.Last, Read: s.Read, Join: s.Join, Left: s.Left, Held: s.Held})
		}
	})
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

type syncResult struct {
	convs []Conv
	err   error
}

// Sync runs SYNC pages until more is false, merging each page into the index
// and saving it; it returns the changed entries. It runs one at a time with
// the automatic syncs: a call during a run waits for it, then shares the one
// run after it. ctx ends the wait, not the run.
func (c *Client) Sync(ctx context.Context) ([]Conv, error) {
	w := make(chan syncResult, 1)
	ran := false
	c.do(func() { ran = true; c.triggerSync(w) })
	if !ran {
		return nil, ErrClosed
	}
	select {
	case r := <-w:
		return r.convs, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, ErrClosed
	}
}

// triggerSync starts a sync run, or asks for exactly one more after the
// running one; w (if any) gets that run's result. Run loop only.
func (c *Client) triggerSync(w chan syncResult) {
	if !c.syncRunning {
		c.syncRunning = true
		if w != nil {
			c.syncCur = append(c.syncCur, w)
		}
		go c.syncRun(c.account)
		return
	}
	c.syncAgain = true
	if w != nil {
		c.syncNext = append(c.syncNext, w)
	}
}

// syncRun runs one sync and reports it to the run loop.
func (c *Client) syncRun(account chan struct{}) {
	convs, err := c.syncPages(account)
	c.do(func() { c.syncDone(convs, err) })
}

func (c *Client) syncPages(account chan struct{}) ([]Conv, error) {
	var changed []Conv
	reset := false
	for {
		var ver int64
		same, ran := false, false
		c.do(func() { ran, same, ver = true, c.account == account, c.st.Index.Ver })
		switch {
		case !ran:
			return changed, ErrClosed
		case !same:
			return changed, ErrLoggedOut
		}
		var resp clientpb.SyncResp
		err := c.requestAs(c.bg, account, clientpb.Cmd_CMD_SYNC_RESP, clientpb.Cmd_CMD_SYNC, &clientpb.SyncReq{Ver: ver},
			func(f clientconn.Frame) (clientpb.MsgCode, error) {
				if err := f.Decode(&resp); err != nil {
					return 0, err
				}
				return resp.Code, nil
			})
		if err != nil {
			return changed, err
		}
		more := false
		ran = false
		c.do(func() { ran = true; more, err = c.mergeSync(account, ver, &resp, &reset, &changed) })
		switch {
		case !ran:
			return changed, ErrClosed
		case err != nil || !more:
			return changed, err
		}
	}
}

var errSyncBehind = errors.New("sdk: sync: the server's ver is behind ours again")

// mergeSync merges one page sent for ver into the index. A page of an
// account that logged out meanwhile is dropped. A server ver below ver
// clears the index once per run, and the run goes on from 0. Run loop only.
func (c *Client) mergeSync(account chan struct{}, ver int64, resp *clientpb.SyncResp, reset *bool, changed *[]Conv) (more bool, err error) {
	if c.account != account {
		return false, ErrLoggedOut
	}
	if resp.Ver < ver {
		if *reset {
			return false, errSyncBehind
		}
		*reset = true
		// Held is the device's own, not the server's: it survives the reset
		// (only Logout and SwitchAccount clear it). Last stays at or above it.
		kept := make(map[string]ConvState)
		for id, old := range c.st.Index.Convs {
			if old.Held > 0 {
				kept[id] = ConvState{Last: old.Held, Held: old.Held}
			}
		}
		c.st.Index = Index{Convs: kept}
		c.save()
		return true, nil
	}
	if len(resp.Entries) == 0 {
		return false, nil
	}
	if c.st.Index.Convs == nil {
		c.st.Index.Convs = make(map[string]ConvState)
	}
	page := make([]Conv, 0, len(resp.Entries))
	for _, e := range resp.Entries {
		// The server's values only grow; read keeps a MarkRead not acknowledged
		// yet, last a notify not synced yet, and held what this device has
		// (the server's values never carry it).
		old := c.st.Index.Convs[e.Conv]
		s := ConvState{Last: max(e.Last, old.Last), Read: max(e.Read, old.Read), Join: e.Join, Left: e.Left, V: e.V, Held: old.Held}
		c.st.Index.Convs[e.Conv] = s
		page = append(page, Conv{ID: e.Conv, Last: s.Last, Read: s.Read, Join: s.Join, Left: s.Left, Held: s.Held})
	}
	c.st.Index.Ver = resp.Entries[len(resp.Entries)-1].V
	c.save()
	*changed = append(*changed, page...)
	c.emit(Event{Kind: EventSynced, Convs: page})
	return resp.More, nil
}

// syncDone hands a run's result to its callers and starts the run asked
// for meanwhile. Run loop only.
func (c *Client) syncDone(convs []Conv, err error) {
	if h := c.cfg.Trace.SyncDone; h != nil {
		h(err)
	}
	for _, w := range c.syncCur {
		w <- syncResult{convs, err}
	}
	c.syncCur, c.syncRunning = nil, false
	if err != nil && !c.quiet(err) {
		c.emit(Event{Kind: EventAnomaly, Err: err})
	}
	if err == nil && !c.cfg.NoAutoSync {
		c.scheduleCatchup()
	}
	if c.syncAgain {
		c.syncAgain = false
		c.syncCur, c.syncNext = c.syncNext, nil
		c.syncRunning = true
		go c.syncRun(c.account)
	}
}

// quiet reports an error of an automatic sync or READ that is not an
// anomaly: the account or the client ended.
func (c *Client) quiet(err error) bool {
	return errors.Is(err, ErrLoggedOut) || errors.Is(err, ErrClosed) || c.bg.Err() != nil
}

// armSyncTick syncs every hb while a stays the online connection.
func (c *Client) armSyncTick(hb time.Duration, a *attempt) {
	c.stopSyncTick()
	var t *time.Timer
	t = time.AfterFunc(hb, func() {
		c.do(func() {
			if c.syncTick == t && c.cur == a && c.online {
				c.triggerSync(nil)
				t.Reset(hb)
			}
		})
	})
	c.syncTick = t
}

func (c *Client) stopSyncTick() {
	if c.syncTick != nil {
		c.syncTick.Stop()
		c.syncTick = nil
	}
}

// save writes c.st; a failure is an anomaly. Run loop only.
func (c *Client) save() {
	if err := c.cfg.Store.Save(c.st); err != nil {
		c.emit(Event{Kind: EventAnomaly, Err: err})
	}
}

// clearIndex is Logout's and SwitchAccount's part: the index, the pending
// READs and the sync asked for after the running one. Run loop only.
func (c *Client) clearIndex() {
	c.stopSyncTick()
	for _, rs := range c.reads {
		if rs.timer != nil {
			rs.timer.Stop()
		}
	}
	c.reads = nil
	c.pullWant, c.pullQueue, c.pulling, c.pulledTo = nil, nil, "", nil
	c.pullCause = nil
	c.stopCatchups()
	for _, w := range c.syncNext {
		w <- syncResult{err: ErrLoggedOut}
	}
	c.syncNext, c.syncAgain = nil, false
	if c.st.Index.Ver != 0 || len(c.st.Index.Convs) != 0 {
		c.st.Index = Index{}
		c.save()
	}
}

// readState is one conversation's READ throttle.
type readState struct {
	want     int64       // the highest position asked for
	acked    int64       // the highest position acknowledged (or dropped)
	inflight bool        // a READ is out
	last     time.Time   // when the last READ went out
	timer    *time.Timer // the next READ, while one waits
}

// MarkRead raises conv's local read position at once and sends READ with
// the highest position asked for, at most once per conv every ReadEvery.
func (c *Client) MarkRead(conv string, seq int64) {
	c.do(func() {
		if c.reads == nil {
			c.reads = make(map[string]*readState)
		}
		rs := c.reads[conv]
		if rs == nil {
			rs = &readState{}
			c.reads[conv] = rs
		}
		if seq <= rs.acked || seq <= rs.want {
			return
		}
		rs.want = seq
		if c.st.Index.Convs == nil {
			c.st.Index.Convs = make(map[string]ConvState)
		}
		s := c.st.Index.Convs[conv]
		s.Read = max(s.Read, seq)
		c.st.Index.Convs[conv] = s
		c.pumpRead(conv, rs)
	})
}

// pumpRead sends rs's READ now, or arms its timer. Run loop only.
func (c *Client) pumpRead(conv string, rs *readState) {
	if rs.inflight || rs.timer != nil || rs.want <= rs.acked {
		return
	}
	if wait := c.cfg.ReadEvery - time.Since(rs.last); !rs.last.IsZero() && wait > 0 {
		rs.timer = time.AfterFunc(wait, func() {
			c.do(func() {
				if c.reads[conv] == rs {
					rs.timer = nil
					c.pumpRead(conv, rs)
				}
			})
		})
		return
	}
	rs.inflight, rs.last = true, time.Now()
	seq, account := rs.want, c.account
	go func() {
		err := c.requestAs(c.bg, account, clientpb.Cmd_CMD_READ_ACK, clientpb.Cmd_CMD_READ, &clientpb.ReadReq{Conv: conv, Seq: seq},
			func(f clientconn.Frame) (clientpb.MsgCode, error) {
				var ack clientpb.ReadAck
				if err := f.Decode(&ack); err != nil {
					return 0, err
				}
				return ack.Code, nil
			})
		c.do(func() { c.readDone(conv, rs, seq, err) })
	}()
}

// readDone records a READ's result. NOT_MEMBER and BAD_REQUEST drop the
// conversation's pending read. Run loop only.
func (c *Client) readDone(conv string, rs *readState, seq int64, err error) {
	if c.reads[conv] != rs {
		return // Logout or SwitchAccount ran
	}
	rs.inflight = false
	var me *MsgError
	switch {
	case err == nil:
		rs.acked = max(rs.acked, seq)
	case errors.As(err, &me):
		rs.acked = max(rs.acked, rs.want)
	case c.quiet(err):
		return
	default:
		c.emit(Event{Kind: EventAnomaly, Err: err})
		rs.acked = max(rs.acked, seq)
	}
	c.pumpRead(conv, rs)
}
