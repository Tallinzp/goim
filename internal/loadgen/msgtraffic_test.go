package loadgen

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/sdk"
)

func msgEnv() Env { return Env{GatewayIDs: []string{"gw-0"}, GatewayAddrs: []string{"127.0.0.1:1"}} }

// offlineEnv is msgEnv with keys, so SDK clients start and try to log in
// (nothing listens on its gateway).
func offlineEnv(t *testing.T) Env {
	t.Helper()
	jwt, err := auth.GenerateKey("k1")
	if err != nil {
		t.Fatal(err)
	}
	env := msgEnv()
	env.NoiseKeyID, env.NoisePublic, env.JWTKey = 1, make([]byte, 32), jwt
	return env
}

func msgConfig() Config {
	return Config{Mode: "sdk", Clients: 2, Rate: 1, UIDPrefix: "x",
		SendEvery: time.Second, One2One: 0.5, GroupSize: 10, BodyBytes: 100}
}

// Review Focus 4: every client has a peer, an odd last client too.
func TestPeerOf(t *testing.T) {
	for _, tc := range []struct{ i, n, want int }{
		{0, 4, 1}, {1, 4, 0}, {2, 4, 3}, {3, 4, 2},
		{4, 5, 3},
		{0, 2, 1}, {1, 2, 0},
	} {
		if got := peerOf(tc.i, tc.n); got != tc.want {
			t.Errorf("peerOf(%d, %d) = %d, want %d", tc.i, tc.n, got, tc.want)
		}
	}
}

func TestBlockOf(t *testing.T) {
	for _, tc := range []struct{ i, n, size, first, count int }{
		{0, 25, 10, 0, 10}, {9, 25, 10, 0, 10}, {10, 25, 10, 10, 10}, {24, 25, 10, 20, 5},
		{20, 21, 10, 20, 1}, // no group
		{2, 3, 10, 0, 3},
	} {
		first, count := blockOf(tc.i, tc.n, tc.size)
		if first != tc.first || count != tc.count {
			t.Errorf("blockOf(%d, %d, %d) = (%d, %d), want (%d, %d)", tc.i, tc.n, tc.size, first, count, tc.first, tc.count)
		}
	}
}

func TestNewRefusesBadMessaging(t *testing.T) {
	for _, tc := range []struct {
		edit func(*Config)
		want string
	}{
		{func(c *Config) { c.Mode, c.PingEvery, c.Timeout = "light", time.Second, time.Second }, "sdk mode"},
		{func(c *Config) { c.Clients = 1 }, "2 clients"},
		{func(c *Config) { c.One2One = -0.1 }, "one2one"},
		{func(c *Config) { c.One2One = 1.1 }, "one2one"},
		{func(c *Config) { c.GroupSize = 1 }, "group size"},
		{func(c *Config) { c.GroupSize = 501 }, "group size"},
		{func(c *Config) { c.BodyBytes = 0 }, "body bytes"},
		{func(c *Config) { c.BodyBytes = 6145 }, "body bytes"},
		{func(c *Config) { c.SendEvery = -time.Second }, "send-every"},
	} {
		cfg := msgConfig()
		tc.edit(&cfg)
		_, err := New(cfg, msgEnv())
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%+v: err %v, want %q", cfg, err, tc.want)
		}
	}
	cfg := msgConfig()
	cfg.SendEvery, cfg.GroupSize, cfg.BodyBytes = 0, 0, 0
	if _, err := New(cfg, msgEnv()); err != nil {
		t.Errorf("messaging off: %v", err)
	}
}

// Review Focus 1: the anti-goal. Without -send-every, sdk mode is as before.
func TestMessagingOffKeepsSDKModeAsItWas(t *testing.T) {
	r, err := New(Config{Mode: "sdk", Clients: 2, Rate: 1, UIDPrefix: "x"}, msgEnv())
	if err != nil {
		t.Fatal(err)
	}
	cfg := r.sdkConfig(&sdkClient{r: r, i: 0})
	if !cfg.NoAutoSync || cfg.Trace.Pull != nil || cfg.Trace.SyncDone != nil {
		t.Fatalf("NoAutoSync %v, Trace.Pull set %v, Trace.SyncDone set %v", cfg.NoAutoSync, cfg.Trace.Pull != nil, cfg.Trace.SyncDone != nil)
	}
	if r.msgs != nil {
		t.Fatal("msgs set without messaging")
	}
	b, err := json.Marshal(r.Stats())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), `"messaging"`) {
		t.Fatalf("stats have a messaging key: %s", b)
	}
}

func TestMessagingOnSyncsAndTraces(t *testing.T) {
	r, err := New(msgConfig(), msgEnv())
	if err != nil {
		t.Fatal(err)
	}
	cfg := r.sdkConfig(&sdkClient{r: r, i: 0, m: newMsgClient(r.msgs.rec, r.uid(0), 0)})
	if cfg.NoAutoSync || cfg.Trace.Pull == nil || cfg.Trace.SyncDone == nil {
		t.Fatalf("NoAutoSync %v, Trace.Pull set %v, Trace.SyncDone set %v", cfg.NoAutoSync, cfg.Trace.Pull != nil, cfg.Trace.SyncDone != nil)
	}
	if len(r.msgs.body) != 100 {
		t.Fatalf("body %d bytes, want 100", len(r.msgs.body))
	}
	m := r.Stats().Messaging
	if m == nil || m.Received == nil || len(m.Received) != 0 || m.SendsOK == nil || len(m.SendsOK) != 0 {
		t.Fatalf("messaging %+v, want empty maps", m)
	}
}

// The client's events reach the message record.
func TestEventsFeedTheMessageRecord(t *testing.T) {
	r, err := New(msgConfig(), msgEnv())
	if err != nil {
		t.Fatal(err)
	}
	sc := &sdkClient{r: r, i: 0, m: newMsgClient(r.msgs.rec, r.uid(0), 0)}
	cfg := r.sdkConfig(sc)
	msg := func(seq int64) *clientpb.Message {
		return &clientpb.Message{Seq: seq, From: "x-1", Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: time.Now().UnixMilli() - 50}
	}
	sc.event(sdk.Event{Kind: sdk.EventOnline})
	cfg.Trace.SyncDone(nil)
	sc.event(sdk.Event{Kind: sdk.EventMessages, Conv: "c:1", Msgs: []*clientpb.Message{msg(1)}})
	m := r.Stats().Messaging
	if m.Received["inline"] != 1 || m.Inline.N != 1 {
		t.Fatalf("received %v, inline n %d, want 1 inline", m.Received, m.Inline.N)
	}
	sc.event(sdk.Event{Kind: sdk.EventWaiting, Wait: sdk.Wait{Kind: sdk.WaitBackoff, D: time.Second}})
	sc.event(sdk.Event{Kind: sdk.EventMessages, Conv: "c:1", Msgs: []*clientpb.Message{msg(2)}, ByPull: true})
	if m := r.Stats().Messaging; m.Catchup.N != 1 {
		t.Fatalf("received %v, catchup n %d, want 1 catchup", m.Received, m.Catchup.N)
	}
}

// Review Focus 5: no stack answers, so no client ever syncs.
func TestFinishCountsOfflineClientsAsUnsynced(t *testing.T) {
	env := offlineEnv(t)
	r, err := New(Config{Mode: "sdk", Clients: 2, Rate: 100, UIDPrefix: "x", SendEvery: time.Second,
		One2One: 0.5, GroupSize: 10, BodyBytes: 10}, env)
	if err != nil {
		t.Fatal(err)
	}
	stop := run(r)
	defer stop()
	waitFor(t, "2 started", 5*time.Second, func() bool { return r.Stats().Started == 2 })
	begin := time.Now()
	r.Finish(time.Second)
	if d := time.Since(begin); d >= 5*time.Second {
		t.Fatalf("Finish took %v", d)
	}
	end := r.Stats().Messaging.End
	if want := (EndCheck{Done: true, Clients: 2, Unsynced: 2, Ms: end.Ms}); end != want {
		t.Fatalf("end %+v, want %+v", end, want)
	}
	begin = time.Now()
	r.Finish(time.Second)
	if d := time.Since(begin); d >= 500*time.Millisecond {
		t.Fatalf("second Finish took %v", d)
	}
	if again := r.Stats().Messaging.End; again != end {
		t.Fatalf("end after a second Finish %+v, want %+v", again, end)
	}
}

func TestFinishWithoutMessagingDoesNothing(t *testing.T) {
	env := offlineEnv(t)
	r, err := New(Config{Mode: "sdk", Clients: 2, Rate: 100, UIDPrefix: "x"}, env)
	if err != nil {
		t.Fatal(err)
	}
	stop := run(r)
	defer stop()
	r.Finish(time.Second)
	if m := r.Stats().Messaging; m != nil {
		t.Fatalf("messaging %+v, want none", m)
	}
}

// A sender that starts after Finish creates no group and sends nothing
// (sc.c is nil: any call into the client would panic).
func TestTalkAfterFinishDoesNothing(t *testing.T) {
	r, err := New(msgConfig(), msgEnv())
	if err != nil {
		t.Fatal(err)
	}
	r.msgs.ctx = context.Background()
	r.Finish(time.Second)
	sc := &sdkClient{r: r, i: 0, m: newMsgClient(r.msgs.rec, r.uid(0), 0)}
	sc.m.setOnline(true)
	sc.talk()
	if m := r.Stats().Messaging; m.GroupsCreated != 0 || len(m.GroupsFailed) != 0 || len(m.SendsOK) != 0 || len(m.SendsFailed) != 0 {
		t.Fatalf("messaging %+v, want no group and no send", m)
	}
}
