package sdk

import (
	"errors"
	"slices"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
)

// onNotify applies the gap rule to one NOTIFY: a seq the device holds is
// ignored; the next seq, with its message inline, is handed to the app; any
// other seq is queued for a pull. A conversation the index never synced
// starts a sync. Run loop only.
func (c *Client) onNotify(n *clientpb.Notify) {
	conv, seq := n.GetConv(), n.GetSeq()
	if conv == "" || seq <= 0 {
		c.emit(Event{Kind: EventAnomaly, Err: errors.New("sdk: bad NOTIFY")})
		return
	}
	if c.st.Index.Convs == nil {
		c.st.Index.Convs = make(map[string]ConvState)
	}
	s := c.st.Index.Convs[conv]
	// A sync in flight may not know the conversation yet, but one sync at a
	// time is enough for a burst; the entry's V stays 0 until a page has it.
	if s.V == 0 && !c.cfg.NoAutoSync && !c.syncRunning {
		c.triggerSync(nil)
	}
	s.Last = max(s.Last, seq)
	held := s.Held
	msg := n.GetMsg()
	inline := msg != nil && msg.Seq == seq && seq == held+1
	if inline {
		s.Held = seq
	}
	c.st.Index.Convs[conv] = s
	switch {
	case seq <= held:
	case inline:
		c.save()
		c.emit(Event{Kind: EventMessages, Conv: conv, Msgs: []*clientpb.Message{msg}})
	default:
		c.queuePull(conv, seq, PullNotify)
	}
}

// pullPagesPerTurn is the pages of one conversation the pull loop takes
// before the conversation goes to the back of the queue.
const pullPagesPerTurn = 4

// queuePull raises pullWant[conv] to seq and queues conv unless it is queued
// or being pulled, then calls pumpPull. cause is kept for Trace.Pull when
// conv had no pullWant entry. Run loop only.
func (c *Client) queuePull(conv string, seq int64, cause PullCause) {
	if c.pullWant == nil {
		c.pullWant = make(map[string]int64)
	}
	if _, ok := c.pullWant[conv]; !ok {
		if c.pullCause == nil {
			c.pullCause = make(map[string]PullCause)
		}
		c.pullCause[conv] = cause
	}
	c.pullWant[conv] = max(c.pullWant[conv], seq)
	c.enqueuePull(conv)
	c.pumpPull()
}

// enqueuePull appends conv to pullQueue unless it is queued or pulled.
func (c *Client) enqueuePull(conv string) {
	if conv != c.pulling && !slices.Contains(c.pullQueue, conv) {
		c.pullQueue = append(c.pullQueue, conv)
	}
}

// pumpPull starts pullRun for the first queued conversation when none runs.
func (c *Client) pumpPull() {
	if c.pulling != "" || len(c.pullQueue) == 0 || c.account == nil {
		return
	}
	conv := c.pullQueue[0]
	c.pullQueue = c.pullQueue[1:]
	c.pulling = conv
	go c.pullRun(c.account, conv)
}

// pullRun pulls conv for account until a page brings nothing new, nothing is
// wanted any more, or pullPagesPerTurn pages are done; then it reports
// pullDone. The loop reads and writes the index on the run loop only.
func (c *Client) pullRun(account chan struct{}, conv string) {
	var err error
	progressed, capped := false, false
	var lastWant int64 // pullWant[conv] at the last merge
	for pages := 0; ; {
		var after, want0 int64
		ran := false
		c.do(func() {
			ran = true
			if c.account != account {
				err = ErrLoggedOut
				return
			}
			after, want0 = c.st.Index.Convs[conv].Held, c.pullWant[conv]
			if h := c.cfg.Trace.Pull; h != nil {
				h(conv, after, c.pullCause[conv])
			}
		})
		if !ran {
			return // the Client is closed
		}
		if err != nil {
			break
		}
		var page Pulled
		req := &clientpb.PullReq{Conv: conv, AfterSeq: after}
		err = c.requestAs(c.bg, account, clientpb.Cmd_CMD_PULL_RESP, clientpb.Cmd_CMD_PULL, req,
			func(f clientconn.Frame) (clientpb.MsgCode, error) {
				var resp clientpb.PullResp
				if err := f.Decode(&resp); err != nil {
					return 0, err
				}
				page = Pulled{Msgs: resp.Msgs, More: resp.More}
				return resp.Code, nil
			})
		if err != nil {
			break
		}
		again := false
		c.do(func() {
			if _, err = c.mergePull(account, conv, page.Msgs); err != nil {
				return
			}
			// A notify that came during the request asks for more, even
			// if this page was empty (it may have been read before the message).
			lastWant = c.pullWant[conv]
			// Held above its value before the request is progress, whether
			// this page or inline notifies moved it.
			progressed = c.st.Index.Convs[conv].Held > after || lastWant > want0
			again = progressed && (page.More || c.st.Index.Convs[conv].Held < c.pullWant[conv])
		})
		pages++
		if err != nil || !again {
			break
		}
		if pages == pullPagesPerTurn {
			capped = true
			break
		}
	}
	if h := c.pullGap; h != nil {
		h(conv)
	}
	c.do(func() { c.pullDone(account, conv, progressed, capped, lastWant, err) })
}

// mergePull hands the page's messages with seq > Held to the app in one
// EventMessages{ByPull: true}, moves Held to the last one, saves, and
// reports whether Held moved. A page of an account that logged out is dropped
// (ErrLoggedOut). Run loop only.
func (c *Client) mergePull(account chan struct{}, conv string, msgs []*clientpb.Message) (advanced bool, err error) {
	if c.account != account {
		return false, ErrLoggedOut
	}
	s := c.st.Index.Convs[conv]
	var fresh []*clientpb.Message
	held := s.Held
	for _, m := range msgs {
		if m.Seq > s.Held {
			fresh = append(fresh, m)
			held = max(held, m.Seq)
		}
	}
	if len(fresh) == 0 {
		return false, nil
	}
	if c.st.Index.Convs == nil {
		c.st.Index.Convs = make(map[string]ConvState)
	}
	s.Held, s.Last = held, max(s.Last, held)
	c.st.Index.Convs[conv] = s
	c.save()
	c.emit(Event{Kind: EventMessages, Conv: conv, Msgs: fresh, ByPull: true})
	return true, nil
}

// pullDone ends the loop's turn on conv: pulling = "". A turn that made
// progress is queued again at the back when it stopped at the page cap
// (capped) or when Held is still below pullWant, which a notify may have
// raised since the last page (lastWant is what pullWant was at the last
// merge: a rise since then counts as progress); otherwise pullWant[conv] is deleted. A turn
// that ended on an error or without progress is dropped, so a notify the
// server cannot satisfy never loops. Then pumpPull. A call for an old
// account does nothing. Run loop only.
func (c *Client) pullDone(account chan struct{}, conv string, progressed, capped bool, lastWant int64, err error) {
	if c.account != account {
		return
	}
	c.pulling = ""
	var me *MsgError
	switch {
	case err == nil:
	case errors.As(err, &me), c.quiet(err):
	default:
		c.emit(Event{Kind: EventAnomaly, Err: err})
	}
	progressed = progressed || c.pullWant[conv] > lastWant
	if err == nil && progressed && (capped || c.st.Index.Convs[conv].Held < c.pullWant[conv]) {
		c.enqueuePull(conv)
	} else {
		// A pull that ended below what was asked, or on a final code (a
		// former member the server refuses), cannot reach it (expired
		// messages): catch-up must not repeat it after every sync.
		if want := c.pullWant[conv]; (err == nil || errors.As(err, &me)) && c.st.Index.Convs[conv].Held < want {
			if c.pulledTo == nil {
				c.pulledTo = make(map[string]int64)
			}
			c.pulledTo[conv] = max(c.pulledTo[conv], want)
		}
		delete(c.pullWant, conv)
		delete(c.pullCause, conv)
	}
	c.pumpPull()
}

// sentSeq is Send's step after an OK: Last = max(Last, seq); seq == Held + 1
// moves Held (no event: the app has the message it sent); seq > Held + 1
// queues a pull. A call for an old account does nothing. Run loop only.
func (c *Client) sentSeq(account <-chan struct{}, conv string, seq int64) {
	if c.account != account || conv == "" || seq <= 0 {
		return
	}
	if c.st.Index.Convs == nil {
		c.st.Index.Convs = make(map[string]ConvState)
	}
	s := c.st.Index.Convs[conv]
	s.Last = max(s.Last, seq)
	held := s.Held
	if seq == held+1 {
		s.Held = seq
	}
	c.st.Index.Convs[conv] = s
	switch {
	case seq == held+1:
		c.save()
	case seq > held+1:
		c.queuePull(conv, seq, PullSend)
	}
}

// readTo is the highest seq the device may fetch in s: Last while the
// user is in the conversation, min(Last, Left) once it left (a former
// member reads up to its leave). Run loop only.
func readTo(s ConvState) int64 {
	if (Conv{Join: s.Join, Left: s.Left}).Active() {
		return s.Last
	}
	return min(s.Last, s.Left)
}

// scheduleCatchup runs after a sync run that ended without error, unless
// NoAutoSync: for every entry with readTo > Held, no pullWant, no timer, and
// readTo above what an earlier pull failed to reach (pulledTo), it arms a
// timer of a random delay from the storm-wait window. When the timer fires
// (the same timer, the same account) it queues the pull of readTo if
// readTo > Held still: a left conversation is fetched up to its leave, so
// the device gets the notice of its leave or removal. Run loop only.
func (c *Client) scheduleCatchup() {
	if c.cfg.NoAutoSync || c.account == nil {
		return
	}
	account := c.account
	for conv, s := range c.st.Index.Convs {
		if to := readTo(s); to <= s.Held || to <= c.pulledTo[conv] {
			continue
		}
		if _, queued := c.pullWant[conv]; queued || c.catchups[conv] != nil {
			continue
		}
		var t *time.Timer
		t = time.AfterFunc(c.pol.w.Storm.Sample(c.cfg.Rand), func() {
			c.do(func() {
				if c.catchups[conv] != t || c.account != account {
					return
				}
				delete(c.catchups, conv)
				if s := c.st.Index.Convs[conv]; readTo(s) > s.Held {
					c.queuePull(conv, readTo(s), PullCatchup)
				}
			})
		})
		if c.catchups == nil {
			c.catchups = make(map[string]*time.Timer)
		}
		c.catchups[conv] = t
	}
}

// stopCatchups stops every catch-up timer. Run loop only.
func (c *Client) stopCatchups() {
	for _, t := range c.catchups {
		t.Stop()
	}
	c.catchups = nil
}

// Catchup pulls conv up to its index's readTo (Last, or Left once the user
// left) through the pull queue (at least one PULL after Held, even when
// readTo <= Held) and hands the new messages to the app by
// EventMessages{ByPull: true}, moving Held. A timer waiting for conv is
// stopped. It returns at once.
func (c *Client) Catchup(conv string) {
	c.do(func() {
		if t := c.catchups[conv]; t != nil {
			t.Stop()
			delete(c.catchups, conv)
		}
		c.queuePull(conv, readTo(c.st.Index.Convs[conv]), PullCatchup)
	})
}
