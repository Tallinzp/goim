package sdk

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
)

// tracePulls records Trace.Pull calls as "a/<after>/<cause>".
type tracePulls struct {
	mu    sync.Mutex
	calls []string
}

func (p *tracePulls) pull(conv string, after int64, cause PullCause) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, fmt.Sprintf("%s/%d/%s", map[string]string{convA: "a", convB: "b"}[conv], after, cause))
}

func (p *tracePulls) String() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return fmt.Sprint(p.calls)
}

// The cause is the one that first queued the conversation: a plain notify,
// then the device's own Send above Held + 1. The pulls are the same as
// without the hook.
func TestTracePullNamesNotifyAndSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convA, 1)
		var tp tracePulls
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, func(cfg *Config) { cfg.Trace.Pull = tp.pull })
		c.Connect()
		r.take()
		g.push(plain(convA, 1))
		wantDelivered(t, r.take(), convA, "[1/p]")
		g.add(convA, 2, 3)
		g.mu.Lock()
		g.acks = []*clientpb.SendAck{{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: convA, Seq: 3}}
		g.mu.Unlock()
		if _, err := c.Send(t.Context(), Outgoing{Conv: convA, Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
		wantDelivered(t, r.take(), convA, "[2/p 3/p]")
		if got := tp.String(); got != "[a/0/notify a/1/send]" {
			t.Fatalf("trace %s, want [a/0/notify a/1/send]", got)
		}
		if got := pullAfters(g); got != "[a/0 a/1]" {
			t.Fatalf("pulls %s, want [a/0 a/1]", got)
		}
	})
}

// The catch-up a sync schedules is named catchup (TestSyncSchedulesCatchup's setup).
func TestTracePullNamesCatchup(t *testing.T) {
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
		var tp tracePulls
		storm := stormWindow(10*time.Second, 10*time.Second)
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, func(cfg *Config) {
			storm(cfg)
			cfg.Trace.Pull = tp.pull
		})
		c.Connect()
		r.take()
		time.Sleep(10 * time.Second)
		evs := r.take()
		if got := tp.String(); got != "[a/0/catchup]" {
			t.Fatalf("trace %s, want [a/0/catchup]", got)
		}
		wantDelivered(t, evs, convA, "[1/p 2/p 3/p]")
	})
}

// SyncDone runs once per sync run: nil after the login sync, the final
// error after a refused one.
func TestTraceSyncDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var calls []error
		syncs := 0
		g := &idxGW{onSync: func(_ int, c *fakeConn, id uint32, ver int64) {
			mu.Lock()
			syncs++
			n := syncs
			mu.Unlock()
			if n == 1 {
				syncResp(c, id, ver, false)
				return
			}
			c.send(clientpb.Cmd_CMD_SYNC_RESP, id, &clientpb.SyncResp{Code: clientpb.MsgCode_MSG_CODE_BAD_REQUEST})
		}}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, syncing(func(cfg *Config) {
			cfg.Trace.SyncDone = func(err error) {
				mu.Lock()
				defer mu.Unlock()
				calls = append(calls, err)
			}
		}))
		c.Connect()
		r.take()
		mu.Lock()
		if len(calls) != 1 || calls[0] != nil {
			t.Fatalf("SyncDone calls %v after the login sync, want [nil]", calls)
		}
		mu.Unlock()
		if _, err := c.Sync(t.Context()); err == nil {
			t.Fatal("Sync: nil error, want BAD_REQUEST")
		}
		r.take()
		mu.Lock()
		defer mu.Unlock()
		var me *MsgError
		if len(calls) != 2 || calls[0] != nil || !errors.As(calls[1], &me) || me.Code != clientpb.MsgCode_MSG_CODE_BAD_REQUEST {
			t.Fatalf("SyncDone calls %v, want [nil, BAD_REQUEST]", calls)
		}
	})
}

func TestPullCauseString(t *testing.T) {
	for _, tc := range []struct {
		p    PullCause
		want string
	}{{PullNotify, "notify"}, {PullSend, "send"}, {PullCatchup, "catchup"}, {PullCause(0), ""}} {
		if got := tc.p.String(); got != tc.want {
			t.Errorf("PullCause(%d).String() = %q, want %q", int(tc.p), got, tc.want)
		}
	}
}
