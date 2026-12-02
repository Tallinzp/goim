package sdk

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"google.golang.org/protobuf/proto"
)

// convGW is a fake gateway with a message log per conversation. It answers
// SYNC through idxGW, PULL from the log, and SEND with the next ack of acks;
// push writes a NOTIFY on the live connection.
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
}

// newConvGW wires idxGW.other to PULL and SEND.
func newConvGW() *convGW {
	g := &convGW{log: make(map[string][]*clientpb.Message)}
	g.idxGW.other = g.handle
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
		answer := func() {
			c.send(clientpb.Cmd_CMD_PULL_RESP, id, resp)
			g.mu.Lock()
			g.inflight--
			g.mu.Unlock()
		}
		if hold != nil {
			go func() { <-hold; answer() }()
		} else {
			answer()
		}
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
	}
	return true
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
