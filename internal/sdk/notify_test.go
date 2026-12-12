package sdk

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"google.golang.org/protobuf/proto"
)

// convGW is a fake gateway with a message log per conversation. It answers
// SYNC through idxGW, PULL from the log, SEND with the next ack of acks,
// and a group command with the next of groupAcks (nil: the connection
// drops); push writes a NOTIFY on the live connection.
type convGW struct {
	idxGW
	mu                    sync.Mutex
	conn                  *fakeConn                                  // the live connection
	log                   map[string][]*clientpb.Message             // per conv, in seq order
	page                  int                                        // PULL page size (0: 100)
	pulls                 []*clientpb.PullReq                        // every PULL, in order
	pullAt                []time.Time                                // when each PULL was read
	hold                  chan struct{}                              // non-nil: each PULL's answer is written by its own goroutine after a receive
	onPull                func(r *clientpb.PullReq) clientpb.MsgCode // nil or OK: a page; else that code, no page
	inflight, maxInflight int                                        // PULLs read and not answered yet
	acks                  []*clientpb.SendAck
	groupAcks             []*clientpb.GroupResp
	groups                []clientpb.Cmd  // every group command, in order
	groupReqs             []proto.Message // their decoded bodies
	held                  sync.WaitGroup  // the goroutines that answer held PULLs
}

// newConvGW wires idxGW.other to PULL and SEND.
func newConvGW() *convGW {
	g := &convGW{log: make(map[string][]*clientpb.Message)}
	g.idxGW.other, g.idxGW.ownPull = g.handle, true
	return g
}

// serve records c as the live connection, then runs idxGW.serve.
func (g *convGW) serve(n int, c *fakeConn) {
	g.mu.Lock()
	g.conn = c
	g.mu.Unlock()
	g.idxGW.serve(n, c)
}

func (g *convGW) handle(_ int, c *fakeConn, id uint32, cmd clientpb.Cmd, body []byte) bool {
	switch cmd {
	case clientpb.Cmd_CMD_PULL:
		var r clientpb.PullReq
		proto.Unmarshal(body, &r)
		resp := &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_OK}
		g.mu.Lock()
		g.pulls, g.pullAt = append(g.pulls, &r), append(g.pullAt, time.Now())
		g.inflight++
		g.maxInflight = max(g.maxInflight, g.inflight)
		if g.onPull != nil {
			resp.Code = g.onPull(&r)
		}
		if resp.Code == clientpb.MsgCode_MSG_CODE_OK {
			size := g.page
			if size == 0 {
				size = 100
			}
			for _, m := range g.log[r.Conv] {
				if m.Seq <= r.AfterSeq {
					continue
				}
				if len(resp.Msgs) == size {
					resp.More = true
					break
				}
				resp.Msgs = append(resp.Msgs, m)
			}
		}
		hold := g.hold
		g.mu.Unlock()
		// The count drops before the answer is written: once it is written,
		// the client may send its next PULL, and that one is not concurrent.
		answer := func() {
			g.mu.Lock()
			g.inflight--
			g.mu.Unlock()
			c.send(clientpb.Cmd_CMD_PULL_RESP, id, resp)
		}
		if hold != nil {
			g.held.Add(1)
			go func() { defer g.held.Done(); <-hold; answer() }()
		} else {
			answer()
		}
	case clientpb.Cmd_CMD_LOGOUT:
		// Held PULLs are answered before the LOGOUT_RESP, while the client still reads.
		g.releaseAll()
		g.held.Wait()
		c.send(clientpb.Cmd_CMD_LOGOUT_RESP, id, nil)
	case clientpb.Cmd_CMD_SEND:
		g.mu.Lock()
		var ack *clientpb.SendAck
		if len(g.acks) > 0 {
			ack, g.acks = g.acks[0], g.acks[1:]
		}
		g.mu.Unlock()
		if ack != nil {
			c.send(clientpb.Cmd_CMD_SEND_ACK, id, ack)
		}
	case clientpb.Cmd_CMD_GROUP_CREATE, clientpb.Cmd_CMD_GROUP_ADD, clientpb.Cmd_CMD_GROUP_LEAVE, clientpb.Cmd_CMD_GROUP_REMOVE:
		req := map[clientpb.Cmd]proto.Message{clientpb.Cmd_CMD_GROUP_CREATE: &clientpb.GroupCreate{},
			clientpb.Cmd_CMD_GROUP_ADD: &clientpb.GroupAdd{}, clientpb.Cmd_CMD_GROUP_LEAVE: &clientpb.GroupLeave{},
			clientpb.Cmd_CMD_GROUP_REMOVE: &clientpb.GroupRemove{}}[cmd]
		proto.Unmarshal(body, req)
		g.mu.Lock()
		g.groups, g.groupReqs = append(g.groups, cmd), append(g.groupReqs, req)
		var ack *clientpb.GroupResp
		if len(g.groupAcks) > 0 {
			ack, g.groupAcks = g.groupAcks[0], g.groupAcks[1:]
		}
		g.mu.Unlock()
		if ack == nil {
			return false
		}
		c.send(clientpb.Cmd_CMD_GROUP_RESP, id, ack)
	}
	return true
}

// holdPulls makes each PULL's answer wait for release; the test's end
// releases what is left, so no goroutine stays blocked in the bubble.
func (g *convGW) holdPulls(t *testing.T) {
	g.mu.Lock()
	g.hold = make(chan struct{}, 64)
	g.mu.Unlock()
	t.Cleanup(g.releaseAll)
}

// release lets n held PULLs be answered, oldest first.
func (g *convGW) release(n int) {
	g.mu.Lock()
	h := g.hold
	g.mu.Unlock()
	for range n {
		h <- struct{}{}
	}
}

// releaseAll answers every held PULL, and every later one at once.
func (g *convGW) releaseAll() {
	g.mu.Lock()
	h := g.hold
	g.hold = nil
	g.mu.Unlock()
	if h != nil {
		close(h)
	}
}

func (g *convGW) live() *fakeConn {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.conn
}

// push writes a NOTIFY on the live connection.
func (g *convGW) push(n *clientpb.Notify) {
	body, _ := proto.Marshal(n)
	g.pushRaw(body)
}

// pushRaw writes a NOTIFY frame with this body (undecodable tests).
func (g *convGW) pushRaw(body []byte) {
	g.live().sendRaw(clientpb.Cmd_CMD_NOTIFY, 0, body)
}

// add logs messages {Seq, From "u2", Body "m<seq>"} to conv.
func (g *convGW) add(conv string, seqs ...int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range seqs {
		g.log[conv] = append(g.log[conv], msgOf(s))
	}
}

func (g *convGW) pullReqs() []*clientpb.PullReq {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*clientpb.PullReq(nil), g.pulls...)
}

func msgOf(seq int64) *clientpb.Message {
	return &clientpb.Message{Seq: seq, From: "u2", Body: []byte(fmt.Sprintf("m%d", seq))}
}

func inline(conv string, seq int64) *clientpb.Notify {
	return &clientpb.Notify{Conv: conv, Seq: seq, Msg: msgOf(seq)}
}

func plain(conv string, seq int64) *clientpb.Notify {
	return &clientpb.Notify{Conv: conv, Seq: seq}
}

// delivered flattens the EventMessages events of conv (all convs when conv
// is "") to "seq/how" strings, "i" for inline and "p" for a pull, e.g.
// ["1/i", "2/p", "3/p"].
func delivered(evs []Event, conv string) []string {
	var out []string
	for _, e := range evs {
		if e.Kind != EventMessages || (conv != "" && e.Conv != conv) {
			continue
		}
		how := "i"
		if e.ByPull {
			how = "p"
		}
		for _, m := range e.Msgs {
			out = append(out, fmt.Sprintf("%d/%s", m.Seq, how))
		}
	}
	return out
}

func convEntry(t *testing.T, c *Client, id string) Conv {
	t.Helper()
	for _, cv := range c.Conversations() {
		if cv.ID == id {
			return cv
		}
	}
	t.Fatalf("no %s in the index %v", id, c.Conversations())
	return Conv{}
}

func TestInlineNotifyIsDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		store := &MemStore{}
		c, r := testClient(t, newFake(t, g.serve), store, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		evs := expect(t, r.take(), EventMessages)
		if e := evs[0]; e.Conv != convA || len(e.Msgs) != 1 || e.Msgs[0].Seq != 1 || string(e.Msgs[0].Body) != "m1" || e.ByPull {
			t.Fatalf("event %+v", e)
		}
		if cv := convEntry(t, c, convA); cv.Held != 1 || cv.Last != 1 {
			t.Fatalf("conv %+v, want Held 1, Last 1", cv)
		}
		if st, _ := store.Load(); st.Index.Convs[convA].Held != 1 {
			t.Fatalf("stored %+v, want Held 1", st.Index.Convs[convA])
		}
		g.push(inline(convA, 2))
		if got := fmt.Sprint(delivered(r.take(), convA)); got != "[2/i]" {
			t.Fatalf("delivered %s, want [2/i]", got)
		}
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
	})
}

func TestNotifyAtOrBelowIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		r.take()
		g.push(inline(convA, 2))
		g.push(plain(convA, 1))
		g.push(plain(convA, 2))
		if evs := r.take(); len(evs) != 0 {
			t.Fatalf("events %v, want none", kinds(evs))
		}
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
	})
}

func TestInlineWithAnotherSeqIsPlain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(&clientpb.Notify{Conv: convA, Seq: 1, Msg: msgOf(2)})
		if evs := r.take(); len(delivered(evs, "")) != 0 {
			t.Fatalf("events %v, want no messages", kinds(evs))
		}
		if cv := convEntry(t, c, convA); cv.Held != 0 {
			t.Fatalf("conv %+v, want Held 0", cv)
		}
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want one after 0", got)
		}
	})
}

func TestUnknownConvTriggersSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 3, false, &clientpb.ConvEntry{Conv: convB, Last: 1, V: 3})
				return
			}
			syncResp(c, id, 4, false, &clientpb.ConvEntry{Conv: convA, Last: 5, V: 4})
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(nil))
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		if got := fmt.Sprint(delivered(r.take(), convA)); got != "[1/i]" {
			t.Fatalf("delivered %s, want [1/i]", got)
		}
		if v := g.syncVers(); fmt.Sprint(v) != "[0 3]" {
			t.Fatalf("SYNC vers %v, want [0 3]", v)
		}
		if cv := convEntry(t, c, convA); cv.Last != 5 || cv.Held != 1 {
			t.Fatalf("conv %+v, want Last 5, Held 1", cv)
		}
		g.push(inline(convA, 2))
		r.take()
		if v := g.syncVers(); fmt.Sprint(v) != "[0 3]" {
			t.Fatalf("SYNC vers %v, want still [0 3]", v)
		}
	})
}

// A burst of notifies for conversations the SYNC does not answer starts one
// sync, not one per notify.
func TestNotifyBurstStartsOneSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		gate := make(chan struct{})
		calls := 0
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if calls++; calls == 2 {
				<-gate // the sync the burst starts, held until the burst is in
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(nil))
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		g.push(inline(convB, 1))
		r.take()
		close(gate)
		r.take()
		if v := g.syncVers(); fmt.Sprint(v) != "[0 0]" {
			t.Fatalf("SYNC vers %v, want [0 0]: one sync for the burst", v)
		}
	})
}

func TestUnknownConvWithoutAutoSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		if got := fmt.Sprint(delivered(r.take(), convA)); got != "[1/i]" {
			t.Fatalf("delivered %s, want [1/i]", got)
		}
		if v := g.syncVers(); len(v) != 0 {
			t.Fatalf("SYNC vers %v, want none", v)
		}
	})
}

func TestBadNotifyIsAnAnomaly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.pushRaw([]byte{0xff})
		expect(t, r.take(), EventAnomaly)
		g.push(plain("", 1))
		expect(t, r.take(), EventAnomaly)
		g.push(plain(convA, 0))
		expect(t, r.take(), EventAnomaly)
		g.push(inline(convA, 1))
		expect(t, r.take(), EventMessages)
	})
}

func TestSyncKeepsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 9, false, &clientpb.ConvEntry{Conv: convA, Last: 5, V: 9})
				return
			}
			syncResp(c, id, 10, false, &clientpb.ConvEntry{Conv: convA, Last: 1, V: 10})
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		r.take()
		if _, err := c.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if cv := convEntry(t, c, convA); cv.Last != 5 || cv.Held != 2 {
			t.Fatalf("conv %+v, want Last 5, Held 2", cv)
		}
		// A page that was answered before the messages must not lower Last.
		if _, err := c.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if cv := convEntry(t, c, convA); cv.Last != 5 || cv.Held != 2 {
			t.Fatalf("conv %+v after a low page, want Last 5, Held 2", cv)
		}
	})
}

func TestNotifyDuringLogoutDoesNotEndTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		var mu sync.Mutex
		var werr error
		wrote := false
		g.idxGW.other = func(n int, c *fakeConn, id uint32, cmd clientpb.Cmd, body []byte) bool {
			if cmd != clientpb.Cmd_CMD_LOGOUT {
				return g.handle(n, c, id, cmd, body)
			}
			g.push(inline(convA, 1))
			time.Sleep(500 * time.Millisecond)
			err := c.send(clientpb.Cmd_CMD_LOGOUT_RESP, 1, nil)
			mu.Lock()
			werr, wrote = err, true
			mu.Unlock()
			return false
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		c.Logout()
		evs := r.take()
		mu.Lock()
		defer mu.Unlock()
		if !wrote || werr != nil {
			t.Fatalf("LOGOUT_RESP written %v, error %v; want written, no error", wrote, werr)
		}
		if len(evs) == 0 || evs[len(evs)-1].Kind != EventLoggedOut {
			t.Fatalf("events %v, want them to end with logged-out", kinds(evs))
		}
		if d := delivered(evs, ""); len(d) != 0 {
			t.Fatalf("delivered %v after Logout began", d)
		}
	})
}

// pullAfters lists the (conv, after) of the PULLs, e.g. "a/0 a/2".
func pullAfters(g *convGW) string {
	var out []string
	for _, p := range g.pullReqs() {
		out = append(out, fmt.Sprintf("%s/%d", map[string]string{convA: "a", convB: "b", convG: "g"}[p.Conv], p.AfterSeq))
	}
	return fmt.Sprint(out)
}

func wantDelivered(t *testing.T, evs []Event, conv, want string) {
	t.Helper()
	if got := fmt.Sprint(delivered(evs, conv)); got != want {
		t.Fatalf("delivered %s, want %s", got, want)
	}
}

func TestGapNotifyPulls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		r.take()
		g.push(inline(convA, 3))
		evs := r.take()
		if p := g.pullReqs(); len(p) != 1 || p[0].Conv != convA || p[0].AfterSeq != 1 || p[0].Limit != 0 {
			t.Fatalf("pulls %v, want one after 1, limit 0", p)
		}
		wantDelivered(t, evs, convA, "[2/p 3/p]")
		if n := len(expect(t, evs, EventMessages)); n != 1 {
			t.Fatalf("%d events, want 1", n)
		}
		if cv := convEntry(t, c, convA); cv.Held != 3 {
			t.Fatalf("conv %+v, want Held 3", cv)
		}
	})
}

func TestPlainNotifyPulls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		wantDelivered(t, r.take(), convA, "[1/p]")
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want [a/0]", got)
		}
	})
}

func TestPullsCoalesce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.page = 2
		g.add(convA, 1, 2, 3, 4)
		g.add(convB, 1)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 2))
		g.push(plain(convA, 4))
		g.push(plain(convA, 3))
		g.push(plain(convB, 1))
		r.take()
		var evs []Event
		for range 3 {
			g.release(1)
			evs = append(evs, r.take()...)
		}
		g.mu.Lock()
		maxInflight := g.maxInflight
		g.mu.Unlock()
		if maxInflight != 1 {
			t.Fatalf("maxInflight %d, want 1", maxInflight)
		}
		if got := pullAfters(g); got != "[a/0 a/2 b/0]" {
			t.Fatalf("pulls %s, want [a/0 a/2 b/0]", got)
		}
		wantDelivered(t, evs, convA, "[1/p 2/p 3/p 4/p]")
		wantDelivered(t, evs, convB, "[1/p]")
	})
}

func TestPullRechecksAfterANotifyDuringIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		r.take()
		g.add(convA, 2)
		g.push(plain(convA, 2))
		r.take()
		var evs []Event
		for range 2 {
			g.release(1)
			evs = append(evs, r.take()...)
		}
		wantDelivered(t, evs, convA, "[1/p 2/p]")
		if got := pullAfters(g); got != "[a/0 a/1]" {
			t.Fatalf("pulls %s, want [a/0 a/1]", got)
		}
	})
}

// A notify that lands after the last page was merged and before pullDone
// only raises pullWant (the conversation is still being pulled). It must not
// be dropped, whether or not the last page made progress.
func TestPullRechecksAfterTheLastPage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		held     bool // inline 1 first: the last page is empty, no progress
		logged   []int64
		first    int64 // the notify that starts the pull
		raised   int64 // the notify in the window
		wantPull string
	}{
		{"no progress", true, []int64{1}, 5, 6, "[a/1 a/1]"},
		{"progress", false, []int64{1}, 1, 3, "[a/0 a/1]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newConvGW()
				g.add(convA, tc.logged...)
				c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
				once := false
				c.pullGap = func(conv string) {
					if !once {
						once = true
						c.do(func() { c.queuePull(conv, tc.raised, PullNotify) })
					}
				}
				c.Connect()
				r.take()
				if tc.held {
					g.push(inline(convA, 1))
					r.take()
				}
				g.push(plain(convA, tc.first))
				r.take()
				if got := pullAfters(g); got != tc.wantPull {
					t.Fatalf("pulls %s, want %s", got, tc.wantPull)
				}
				has := true
				c.do(func() { _, has = c.pullWant[convA] })
				if has {
					t.Fatal("pullWant still has convA")
				}
			})
		})
	}
}

func TestPullStopsWhenNothingNew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 9))
		wantDelivered(t, r.take(), convA, "[1/p]")
		if got := pullAfters(g); got != "[a/0 a/1]" {
			t.Fatalf("pulls %s, want [a/0 a/1]", got)
		}
		has := true
		c.do(func() { _, has = c.pullWant[convA] })
		if has {
			t.Fatal("pullWant still has convA")
		}
		g.push(plain(convA, 9))
		r.take()
		if got := pullAfters(g); got != "[a/0 a/1 a/1]" {
			t.Fatalf("pulls %s, want one more after 1", got)
		}
	})
}

func TestPullPagesUntilNoMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.page = 2
		g.add(convA, 1, 2, 3, 4, 5)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 5))
		wantDelivered(t, r.take(), convA, "[1/p 2/p 3/p 4/p 5/p]")
		if got := pullAfters(g); got != "[a/0 a/2 a/4]" {
			t.Fatalf("pulls %s, want [a/0 a/2 a/4]", got)
		}
	})
}

func TestPullPageStartingAheadIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 50, 51)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 51))
		wantDelivered(t, r.take(), convA, "[50/p 51/p]")
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want [a/0]", got)
		}
		if cv := convEntry(t, c, convA); cv.Held != 51 {
			t.Fatalf("conv %+v, want Held 51", cv)
		}
	})
}

func TestLongHistoryDoesNotStarveOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.page = 2
		for s := int64(1); s <= 20; s++ {
			g.add(convA, s)
		}
		g.add(convB, 1)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 20))
		g.push(plain(convB, 1))
		evs := r.take()
		for range 12 {
			g.release(1)
			evs = append(evs, r.take()...)
		}
		want := "[a/0 a/2 a/4 a/6 b/0 a/8 a/10 a/12 a/14 a/16 a/18]"
		if got := pullAfters(g); got != want {
			t.Fatalf("pulls %s, want %s", got, want)
		}
		var all []string
		for s := 1; s <= 20; s++ {
			all = append(all, fmt.Sprintf("%d/p", s))
		}
		wantDelivered(t, evs, convA, fmt.Sprint(all))
		wantDelivered(t, evs, convB, "[1/p]")
	})
}

func TestOutOfOrderNotifiesDeliverOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		evs := r.take()
		g.push(inline(convA, 3))
		evs = append(evs, r.take()...)
		g.push(inline(convA, 2))
		evs = append(evs, r.take()...)
		g.release(1)
		evs = append(evs, r.take()...)
		wantDelivered(t, evs, convA, "[1/i 2/i 3/p]")
	})
}

// Inline notifies that move Held during a PULL make its page stale (all seqs
// at or below Held). That is still progress: the pull must go on to its want.
func TestPullGoesOnWhenInlineNotifiesOvertakeThePage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.page = 2
		g.add(convA, 1, 2)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 5)) // the PULL after 0 is read with a log of 1, 2
		r.take()
		g.add(convA, 3, 4, 5)
		g.push(inline(convA, 1))
		evs := r.take()
		g.push(inline(convA, 2))
		evs = append(evs, r.take()...)
		g.releaseAll()
		evs = append(evs, r.take()...)
		wantDelivered(t, evs, convA, "[1/i 2/i 3/p 4/p 5/p]")
	})
}

func TestPullNotMemberStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convB, 1)
		g.onPull = func(r *clientpb.PullReq) clientpb.MsgCode {
			if r.Conv == convA {
				return clientpb.MsgCode_MSG_CODE_NOT_MEMBER
			}
			return clientpb.MsgCode_MSG_CODE_OK
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		if evs := r.take(); len(evs) != 0 {
			t.Fatalf("events %v, want none", kinds(evs))
		}
		g.push(plain(convB, 1))
		wantDelivered(t, r.take(), convB, "[1/p]")
		g.push(plain(convA, 1))
		r.take()
		if got := pullAfters(g); got != "[a/0 b/0 a/0]" {
			t.Fatalf("pulls %s, want [a/0 b/0 a/0]", got)
		}
	})
}

func TestPullRetriesUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		n := 0
		g.onPull = func(*clientpb.PullReq) clientpb.MsgCode {
			if n++; n == 1 {
				return clientpb.MsgCode_MSG_CODE_UNAVAILABLE
			}
			return clientpb.MsgCode_MSG_CODE_OK
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		var evs []Event
		for range 4 { // the retry waits 1-3s of fake time
			time.Sleep(time.Second)
			evs = append(evs, r.take()...)
		}
		wantDelivered(t, evs, convA, "[1/p]")
		g.mu.Lock()
		at := append([]time.Time(nil), g.pullAt...)
		g.mu.Unlock()
		if len(at) != 2 {
			t.Fatalf("%d pulls, want 2", len(at))
		}
		if d := at[1].Sub(at[0]); d < time.Second || d > 3*time.Second {
			t.Fatalf("retry after %v, want 1-3s", d)
		}
	})
}

func TestPullEndsAtLogout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		g.holdPulls(t)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		r.take() // the PULL is read and held
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want [a/0]", got)
		}
		c.Logout() // the fake answers the held PULL, then the LOGOUT
		evs := r.take()
		for _, e := range evs {
			if e.Kind == EventMessages || e.Kind == EventAnomaly {
				t.Fatalf("events %v, want no messages or anomaly", kinds(evs))
			}
		}
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		wantDelivered(t, r.take(), convA, "[1/p]")
		if got := pullAfters(g); got != "[a/0 a/0]" {
			t.Fatalf("pulls %s, want [a/0 a/0]", got)
		}
	})
}

func TestSendMovesHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 4, 5, 6)
		ack := func(seq int64) *clientpb.SendAck {
			return &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: convA, Seq: seq}
		}
		g.acks = []*clientpb.SendAck{ack(3), ack(6), ack(2)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		r.take()
		send := func() {
			t.Helper()
			if _, err := c.Send(t.Context(), Outgoing{Conv: convA, Body: []byte("x")}); err != nil {
				t.Fatal(err)
			}
		}
		send()
		if evs := r.take(); len(evs) != 0 {
			t.Fatalf("events %v, want none", kinds(evs))
		}
		if cv := convEntry(t, c, convA); cv.Held != 3 {
			t.Fatalf("conv %+v, want Held 3", cv)
		}
		g.push(inline(convA, 4))
		wantDelivered(t, r.take(), convA, "[4/i]")
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
		send() // seq 6: 5 is missing
		wantDelivered(t, r.take(), convA, "[5/p 6/p]")
		if got := pullAfters(g); got != "[a/4]" {
			t.Fatalf("pulls %s, want [a/4]", got)
		}
		if cv := convEntry(t, c, convA); cv.Last < 6 {
			t.Fatalf("conv %+v, want Last >= 6", cv)
		}
		send() // seq 2, at or below Held
		if evs := r.take(); len(evs) != 0 {
			t.Fatalf("events %v, want none", kinds(evs))
		}
		if cv := convEntry(t, c, convA); cv.Held != 6 {
			t.Fatalf("conv %+v, want Held 6", cv)
		}
	})
}

// stormWindow makes the catch-up delay come from [lo, hi].
func stormWindow(lo, hi time.Duration) func(*Config) {
	return syncing(func(cfg *Config) {
		cfg.Windows = DefaultWindows()
		cfg.Windows.Storm = Window{lo, hi}
	})
}

func convEntryPB(conv string, last, v int64) *clientpb.ConvEntry {
	return &clientpb.ConvEntry{Conv: conv, Last: last, V: v}
}

func TestSyncSchedulesCatchup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 1, false, convEntryPB(convA, 3, 1))
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(10*time.Second, 10*time.Second))
		c.Connect()
		r.take()
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v right after the sync, want none", p)
		}
		time.Sleep(10 * time.Second)
		evs := r.take()
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want [a/0]", got)
		}
		wantDelivered(t, evs, convA, "[1/p 2/p 3/p]")
	})
}

// A left conversation is caught up to Left: the device gets the notice of
// its leave or removal.
func TestCatchupPullsALeftConversationUpToLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convG, 1, 2, 3)
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 1, false, &clientpb.ConvEntry{Conv: convG, Last: 3, Join: 1, Left: 3, V: 1})
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(10*time.Second, 10*time.Second))
		c.Connect()
		r.take()
		time.Sleep(10 * time.Second)
		evs := r.take()
		if got := pullAfters(g); got != "[g/0]" {
			t.Fatalf("pulls %s, want [g/0]", got)
		}
		wantDelivered(t, evs, convG, "[1/p 2/p 3/p]")
		if convEntry(t, c, convG).Active() {
			t.Fatal("convG is active, want left")
		}
	})
}

// A left conversation whose catch-up pull the server refuses (NOT_MEMBER:
// the former entry was dropped) is not pulled again after the next sync.
func TestRefusedCatchupIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convG, 1, 2, 3)
		g.onPull = func(*clientpb.PullReq) clientpb.MsgCode { return clientpb.MsgCode_MSG_CODE_NOT_MEMBER }
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 1, false, &clientpb.ConvEntry{Conv: convG, Last: 3, Join: 1, Left: 3, V: 1})
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(10*time.Second, 10*time.Second))
		c.Connect()
		r.take()
		time.Sleep(10 * time.Second)
		r.take()
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Second)
		r.take()
		if got := pullAfters(g); got != "[g/0]" {
			t.Fatalf("pulls %s, want [g/0] once", got)
		}
	})
}

// A sync that marks the user as left (Left 3 below Last 5) while a catch-up
// timer waits: the timer pulls up to Left only, and nothing when Held is
// there already. The log ends at 3, so a pull up to Last would repeat.
func TestCatchupTimerRechecksReadTo(t *testing.T) {
	for _, tc := range []struct {
		held  int64
		pulls string
	}{{3, "[]"}, {2, "[a/2]"}} {
		t.Run(fmt.Sprint("held", tc.held), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newConvGW()
				g.add(convA, 1, 2, 3)
				g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
					if ver == 0 {
						syncResp(c, id, 1, false, convEntryPB(convA, 5, 1))
						return
					}
					syncResp(c, id, 2, false, &clientpb.ConvEntry{Conv: convA, Last: 5, Join: 1, Left: 3, V: 2})
				}
				c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(10*time.Second, 10*time.Second))
				c.Connect()
				r.take()
				time.Sleep(time.Second)
				for seq := int64(1); seq <= tc.held; seq++ {
					g.push(inline(convA, seq))
				}
				r.take()
				if _, err := c.Sync(context.Background()); err != nil {
					t.Fatal(err)
				}
				r.take()
				if convEntry(t, c, convA).Active() {
					t.Fatal("convA is still active after the sync")
				}
				time.Sleep(20 * time.Second)
				r.take()
				if got := pullAfters(g); got != tc.pulls {
					t.Fatalf("pulls %s, want %s", got, tc.pulls)
				}
				if cv := convEntry(t, c, convA); cv.Held != 3 {
					t.Fatalf("conv %+v, want Held 3", cv)
				}
			})
		})
	}
}

func TestCatchupDelaysAreSpread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		var es []*clientpb.ConvEntry
		for i := range 20 {
			conv := fmt.Sprintf("s:app:a:x%d", i)
			g.add(conv, 1)
			es = append(es, convEntryPB(conv, 1, int64(i+1)))
		}
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 20, false, es...)
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(0, 20*time.Second))
		c.Connect()
		r.take()
		time.Sleep(20 * time.Second)
		evs := r.take()
		if n := len(delivered(evs, "")); n != 20 {
			t.Fatalf("delivered %d messages, want 20", n)
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		t0 := g.syncAt[0]
		same := true
		for _, at := range g.pullAt {
			if at.Before(t0) || at.After(t0.Add(20*time.Second)) {
				t.Fatalf("PULL at %v outside [%v, +20s]", at, t0)
			}
			same = same && at.Equal(g.pullAt[0])
		}
		if len(g.pullAt) != 20 || same {
			t.Fatalf("%d PULLs, all at one time: %v", len(g.pullAt), same)
		}
	})
}

func TestCatchupSkipsWhatIsQueuedOrHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		var last, v atomic.Int64
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if last.Load() == 0 {
				syncResp(c, id, ver, false)
				return
			}
			syncResp(c, id, v.Load(), false, convEntryPB(convA, last.Load(), v.Load()))
		}
		storm := stormWindow(10*time.Second, 10*time.Second)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, func(cfg *Config) {
			storm(cfg)
			cfg.RequestTimeout = time.Hour // the held PULL is not retried
		})
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		r.take()
		last.Store(2)
		v.Store(5)
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(15 * time.Second)
		r.take()
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none (Last 2 is held)", p)
		}
		g.holdPulls(t)
		g.push(plain(convA, 3))
		r.take() // the PULL is read and held
		last.Store(3)
		v.Store(6)
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(15 * time.Second)
		r.take()
		if got := pullAfters(g); got != "[a/2]" {
			t.Fatalf("pulls %s, want only the notify's [a/2]", got)
		}
	})
}

func TestNoCatchupWithoutAutoSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			syncResp(c, id, 1, false, convEntryPB(convA, 3, 1))
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil) // NoAutoSync
		c.Connect()
		r.take()
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		r.take()
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
	})
}

func TestCatchupMovesHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		for i := int64(1); i <= 10; i++ {
			g.add(convA, i)
		}
		var on atomic.Bool
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if on.Load() {
				syncResp(c, id, 1, false, convEntryPB(convA, 10, 1))
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(60*time.Second, 60*time.Second))
		c.Connect()
		r.take()
		g.push(inline(convA, 1))
		g.push(inline(convA, 2))
		g.push(inline(convA, 3))
		r.take()
		on.Store(true)
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		r.take()
		c.Catchup(convA)
		wantDelivered(t, r.take(), convA, "[4/p 5/p 6/p 7/p 8/p 9/p 10/p]")
		if got := pullAfters(g); got != "[a/3]" {
			t.Fatalf("pulls %s, want [a/3]", got)
		}
		time.Sleep(61 * time.Second)
		r.take()
		if got := pullAfters(g); got != "[a/3]" {
			t.Fatalf("pulls %s after the timer's time, want still [a/3]", got)
		}
		g.add(convA, 11)
		g.push(inline(convA, 11))
		wantDelivered(t, r.take(), convA, "[11/i]")
		c.Catchup(convA)
		wantDelivered(t, r.take(), convA, "[]")
		if got := pullAfters(g); got != "[a/3 a/11]" {
			t.Fatalf("pulls %s, want [a/3 a/11]", got)
		}
	})
}

func TestCatchupTimersStopAtLogout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1, 2, 3)
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 1, false, convEntryPB(convA, 3, 1))
				return
			}
			syncResp(c, id, ver, false)
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(10*time.Second, 10*time.Second))
		c.Connect()
		r.take()
		c.Logout()
		r.take()
		var timers int
		c.do(func() { timers = len(c.catchups) })
		if timers != 0 {
			t.Fatalf("%d catch-up timers after Logout, want none", timers)
		}
		time.Sleep(20 * time.Second)
		r.take()
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v after Logout, want none", p)
		}
	})
}

// A pull that cannot reach Last (the message expired) is not repeated after
// every later sync.
func TestCatchupDoesNotRepeatAPullThatCannotReachLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW() // the log holds nothing: seq 5 is gone
		g.onSync = func(_ int, c *fakeConn, id uint32, ver int64) {
			syncResp(c, id, 1, false, convEntryPB(convA, 5, 1))
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, stormWindow(time.Second, time.Second))
		c.Connect()
		r.take()
		time.Sleep(5 * time.Second)
		r.take()
		if _, err := c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		r.take()
		if got := pullAfters(g); got != "[a/0]" {
			t.Fatalf("pulls %s, want one [a/0]", got)
		}
	})
}
