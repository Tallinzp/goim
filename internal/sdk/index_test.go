package sdk

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"google.golang.org/protobuf/proto"
)

// idxGW is a fake gateway for the index: it records every SYNC and READ
// and answers them with onSync and onRead (nil reply: no answer).
type idxGW struct {
	mu     sync.Mutex
	resp   *clientpb.LoginResp
	syncs  []int64 // the ver of each SYNC
	syncAt []time.Time
	reads  []*clientpb.ReadReq
	readAt []time.Time
	onSync func(n int, c *fakeConn, id uint32, ver int64)                          // default: an empty OK page at ver
	onRead func(r *clientpb.ReadReq) clientpb.MsgCode                              // default: OK
	other  func(n int, c *fakeConn, id uint32, cmd clientpb.Cmd, body []byte) bool // false: end the connection
	// ownPull: other answers PULL; otherwise a PULL gets an empty OK page, so
	// the catch-up pulls of a sync with Last > 0 emit nothing.
	ownPull bool
}

func (g *idxGW) serve(n int, c *fakeConn) {
	if c.online(g.resp) == nil {
		return
	}
	for {
		cmd, id, body, err := c.recvFrame()
		if err != nil {
			return
		}
		switch cmd {
		case clientpb.Cmd_CMD_SYNC:
			var m clientpb.SyncReq
			proto.Unmarshal(body, &m)
			g.mu.Lock()
			g.syncs, g.syncAt = append(g.syncs, m.Ver), append(g.syncAt, time.Now())
			fn := g.onSync
			g.mu.Unlock()
			if fn == nil {
				c.send(clientpb.Cmd_CMD_SYNC_RESP, id, &clientpb.SyncResp{Code: clientpb.MsgCode_MSG_CODE_OK, Ver: m.Ver})
			} else {
				fn(n, c, id, m.Ver)
			}
		case clientpb.Cmd_CMD_READ:
			m := &clientpb.ReadReq{}
			proto.Unmarshal(body, m)
			g.mu.Lock()
			g.reads, g.readAt = append(g.reads, m), append(g.readAt, time.Now())
			fn := g.onRead
			g.mu.Unlock()
			code := clientpb.MsgCode_MSG_CODE_OK
			if fn != nil {
				code = fn(m)
			}
			c.send(clientpb.Cmd_CMD_READ_ACK, id, &clientpb.ReadAck{Code: code})
		case clientpb.Cmd_CMD_PULL:
			if g.ownPull {
				if g.other != nil && !g.other(n, c, id, cmd, body) {
					return
				}
			} else {
				c.send(clientpb.Cmd_CMD_PULL_RESP, id, &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_OK})
			}
		default:
			if g.other != nil && !g.other(n, c, id, cmd, body) {
				return
			}
		}
	}
}

func (g *idxGW) syncVers() []int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]int64(nil), g.syncs...)
}

func (g *idxGW) readReqs() ([]*clientpb.ReadReq, []time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*clientpb.ReadReq(nil), g.reads...), append([]time.Time(nil), g.readAt...)
}

func syncResp(c *fakeConn, id uint32, ver int64, more bool, es ...*clientpb.ConvEntry) {
	c.send(clientpb.Cmd_CMD_SYNC_RESP, id, &clientpb.SyncResp{Code: clientpb.MsgCode_MSG_CODE_OK, Entries: es, More: more, Ver: ver})
}

// syncing turns the automatic sync on (testClient turns it off).
func syncing(mod func(*Config)) func(*Config) {
	return func(cfg *Config) {
		cfg.NoAutoSync = false
		if mod != nil {
			mod(cfg)
		}
	}
}

const convA, convB = "s:app:a:b", "s:app:a:c"

func TestSyncAfterLogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 7, true, &clientpb.ConvEntry{Conv: convA, Last: 3, V: 4}, &clientpb.ConvEntry{Conv: convB, Last: 9, Read: 2, V: 7})
				return
			}
			syncResp(c, id, 7, false)
		}}
		store := &MemStore{}
		c, r := testClient(t, newFake(t, g.serve), store, syncing(nil))
		c.Connect()
		evs := expect(t, r.take(), EventConnecting, EventOnline, EventSynced)
		if len(evs[2].Convs) != 2 {
			t.Fatalf("EventSynced convs %v", evs[2].Convs)
		}
		if v := g.syncVers(); fmt.Sprint(v) != "[0 7]" {
			t.Fatalf("SYNC vers %v, want [0 7]", v)
		}
		want := []Conv{{ID: convA, Last: 3}, {ID: convB, Last: 9, Read: 2}}
		if got := c.Conversations(); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("Conversations = %v, want %v", got, want)
		}
		if st, _ := store.Load(); st.Index.Ver != 7 || len(st.Index.Convs) != 2 {
			t.Fatalf("stored index %+v", st.Index)
		}
	})
}

func TestSyncEveryHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{resp: &clientpb.LoginResp{HeartbeatS: 1}, onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 5, false, &clientpb.ConvEntry{Conv: convA, Last: 1, V: 5})
				return
			}
			syncResp(c, id, ver, false)
		}}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(func(cfg *Config) {
			cfg.Heartbeat = HeartbeatRange{Min: time.Second, Max: time.Minute}
		}))
		start := time.Now()
		c.Connect()
		r.take()
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		g.mu.Lock()
		defer g.mu.Unlock()
		if len(g.syncs) != 2 || g.syncs[1] != 5 || g.syncAt[1].Sub(start) > 1500*time.Millisecond {
			t.Fatalf("SYNCs %v at %v, want a second one carrying ver 5 within 1.5s", g.syncs, g.syncAt)
		}
	})
}

func TestSyncCoalesces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		g := &idxGW{onSync: func(n int, c *fakeConn, id uint32, ver int64) {
			if n == 1 {
				<-release // the first SYNC waits; later ones pass
			}
			syncResp(c, id, 0, false)
		}}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(nil))
		c.Connect()
		r.take()
		errs := make(chan error, 2)
		for range 2 {
			go func() { _, err := c.Sync(t.Context()); errs <- err }()
		}
		synctest.Wait()
		if n := len(g.syncVers()); n != 1 {
			t.Fatalf("%d SYNCs before the answer, want 1", n)
		}
		close(release)
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if n := len(g.syncVers()); n != 2 {
			t.Fatalf("%d SYNCs, want 2 (one more after the first)", n)
		}
	})
}

// Review Focus 3: the device's ver is ahead of the server's.
func TestSyncResetsWhenServerVerIsBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 50 {
				syncResp(c, id, 10, false)
				return
			}
			syncResp(c, id, 10, false, &clientpb.ConvEntry{Conv: convB, Last: 4, V: 10})
		}}
		store := &MemStore{st: State{Index: Index{Ver: 50, Convs: map[string]ConvState{convA: {Last: 8, V: 50, Held: 6}}}}}
		c, r := testClient(t, newFake(t, g.serve), store, syncing(nil))
		c.Connect()
		r.take()
		if v := g.syncVers(); fmt.Sprint(v) != "[50 0]" {
			t.Fatalf("SYNC vers %v, want [50 0]", v)
		}
		// The server's values are dropped; Held is the device's own and stays,
		// with Last kept at or above it.
		want := []Conv{{ID: convA, Last: 6, Held: 6}, {ID: convB, Last: 4}}
		if got := c.Conversations(); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("Conversations = %v, want %v", got, want)
		}
		if st, _ := store.Load(); st.Index.Ver != 10 {
			t.Fatalf("stored ver %d, want 10", st.Index.Ver)
		}
	})
}

// Review Focus 4: a page of the old account after SwitchAccount is dropped.
func TestSyncOfOldAccountIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var held uint32
		g := &idxGW{onSync: func(n int, c *fakeConn, id uint32, ver int64) {
			if n == 1 {
				held = id // answered after the Logout
				return
			}
			syncResp(c, id, 0, false)
		}}
		g.other = func(n int, c *fakeConn, _ uint32, cmd clientpb.Cmd, _ []byte) bool {
			if cmd == clientpb.Cmd_CMD_LOGOUT {
				syncResp(c, held, 3, false, &clientpb.ConvEntry{Conv: convA, Last: 1, V: 3})
				c.send(clientpb.Cmd_CMD_LOGOUT_RESP, 1, nil)
			}
			return true
		}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(nil))
		c.Connect()
		r.take()
		c.SwitchAccount(func(context.Context, bool) (string, error) { return "tok-b", nil })
		for _, e := range r.take() {
			if e.Kind == EventSynced {
				t.Fatalf("EventSynced %v after SwitchAccount", e.Convs)
			}
		}
		if got := c.Conversations(); len(got) != 0 {
			t.Fatalf("the new account's Conversations = %v, want none", got)
		}
	})
}

func TestIndexPersistsAcrossRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			if ver == 0 {
				syncResp(c, id, 6, false, &clientpb.ConvEntry{Conv: convA, Last: 2, Read: 1, V: 6})
				return
			}
			syncResp(c, id, ver, false)
		}}
		store := &MemStore{}
		f := newFake(t, g.serve)
		c, r := testClient(t, f, store, syncing(nil))
		c.Connect()
		r.take()
		before := c.Conversations()
		c.Close()
		c2, r2 := testClient(t, f, store, syncing(nil))
		if got := c2.Conversations(); fmt.Sprint(got) != fmt.Sprint(before) || len(got) != 1 {
			t.Fatalf("after restart %v, want %v", got, before)
		}
		c2.Connect()
		r2.take()
		if v := g.syncVers(); fmt.Sprint(v) != "[0 6]" {
			t.Fatalf("SYNC vers %v, want [0 6]", v)
		}
	})
}

func TestLogoutClearsTheIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			syncResp(c, id, 6, false, &clientpb.ConvEntry{Conv: convA, Last: 2, V: 6})
		}}
		g.other = func(_ int, c *fakeConn, _ uint32, cmd clientpb.Cmd, _ []byte) bool {
			if cmd == clientpb.Cmd_CMD_LOGOUT {
				c.send(clientpb.Cmd_CMD_LOGOUT_RESP, 1, nil)
			}
			return true
		}
		store := &MemStore{}
		c, r := testClient(t, newFake(t, g.serve), store, syncing(nil))
		c.Connect()
		r.take()
		if len(c.Conversations()) != 1 {
			t.Fatal("no entry before Logout")
		}
		c.Logout()
		if got := c.Conversations(); len(got) != 0 {
			t.Fatalf("Conversations after Logout = %v", got)
		}
		if st, _ := store.Load(); st.Index.Ver != 0 || len(st.Index.Convs) != 0 {
			t.Fatalf("stored index after Logout %+v", st.Index)
		}
	})
}

func TestMarkReadIsThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(func(cfg *Config) { cfg.ReadEvery = 200 * time.Millisecond }))
		c.Connect()
		r.take()
		start := time.Now()
		c.MarkRead(convA, 1)
		c.MarkRead(convA, 2)
		c.MarkRead(convA, 3)
		if got := c.Conversations(); len(got) != 1 || got[0].Read != 3 {
			t.Fatalf("Conversations = %v, want %s with Read 3 at once", got, convA)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		reads, at := g.readReqs()
		if len(reads) != 2 || reads[0].Seq != 1 || reads[1].Seq != 3 || at[0] != start || at[1].Sub(start) != 200*time.Millisecond {
			t.Fatalf("READs %v at %v, want seq 1 now and seq 3 after 200ms", reads, at)
		}
		c.MarkRead(convA, 3)
		time.Sleep(time.Second)
		synctest.Wait()
		if reads, _ := g.readReqs(); len(reads) != 2 {
			t.Fatalf("%d READs after a repeated MarkRead, want 2", len(reads))
		}
	})
}

func TestMarkReadStopsOnNotMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &idxGW{onRead: func(*clientpb.ReadReq) clientpb.MsgCode { return clientpb.MsgCode_MSG_CODE_NOT_MEMBER }}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(nil))
		c.Connect()
		r.take()
		c.MarkRead(convA, 4)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if reads, _ := g.readReqs(); len(reads) != 1 {
			t.Fatalf("%d READs, want 1 (NOT_MEMBER is final)", len(reads))
		}
		for _, e := range r.take() {
			if e.Kind == EventAnomaly && !errors.As(e.Err, new(*MsgError)) {
				t.Fatalf("anomaly %v", e.Err)
			}
		}
	})
}

// A READ asked for as one account never goes out as the next one.
func TestMarkReadDoesNotCrossSwitchAccount(t *testing.T) {
	for i := range 30 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				onConn2 := 0
				g := &idxGW{}
				g.onRead = func(*clientpb.ReadReq) clientpb.MsgCode { return clientpb.MsgCode_MSG_CODE_OK }
				g.other = func(n int, c *fakeConn, _ uint32, cmd clientpb.Cmd, _ []byte) bool {
					if cmd == clientpb.Cmd_CMD_LOGOUT {
						c.send(clientpb.Cmd_CMD_LOGOUT_RESP, 1, nil)
						return false
					}
					return true
				}
				serve := g.serve
				f := newFake(t, func(n int, c *fakeConn) {
					if n == 1 {
						// The first connection never answers: the READ waits.
						if c.online(nil) == nil {
							return
						}
						for {
							cmd, _, _, err := c.recvFrame()
							if err != nil {
								return
							}
							if cmd == clientpb.Cmd_CMD_LOGOUT {
								c.send(clientpb.Cmd_CMD_LOGOUT_RESP, 1, nil)
								return
							}
						}
					}
					g.onRead = func(*clientpb.ReadReq) clientpb.MsgCode {
						mu.Lock()
						onConn2++
						mu.Unlock()
						return clientpb.MsgCode_MSG_CODE_OK
					}
					serve(n, c)
				})
				c, r := testClient(t, f, &MemStore{}, syncing(nil))
				c.Connect()
				r.take()
				c.MarkRead(convA, 9)
				c.SwitchAccount(func(context.Context, bool) (string, error) { return "tok-b", nil })
				time.Sleep(10 * time.Second)
				synctest.Wait()
				mu.Lock()
				defer mu.Unlock()
				if onConn2 != 0 {
					t.Fatalf("%d READs of the old account went out on the new account's connection", onConn2)
				}
			})
		})
	}
}
