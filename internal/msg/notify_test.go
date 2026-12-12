package msg

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

// Timing (2-core box, -race): the split tests set NotifyLinger 2s, so only the
// count or byte cap cuts a batch while the test enqueues; tails arrive after
// the linger. No test asserts a wall time below 100ms.

func notifyCfg(mut func(*Config)) Config {
	c := DefaultConfig()
	c.NotifyLinger = 5 * time.Millisecond
	if mut != nil {
		mut(&c)
	}
	return c
}

// mkMsg returns a message with an inline body of n bytes.
func mkMsg(seq int64, n int) *notifyMsg {
	p := &pb.NotifyMsg{Conv: "c", Seq: seq, Msg: &clientpb.Message{Seq: seq, Body: make([]byte, n)}}
	return &notifyMsg{pb: p, size: proto.Size(p) + 8}
}

type notifyEnv struct {
	n     *notifier
	m     *Metrics
	dials interface{ Load() int64 }
}

func newNotifyEnv(t *testing.T, cfg Config, addrs map[string]string) notifyEnv {
	t.Helper()
	dial, dials := staticDial(addrs)
	m := NewMetrics(prometheus.NewRegistry())
	n := newNotifier(cfg, m, dial)
	t.Cleanup(n.close)
	return notifyEnv{n: n, m: m, dials: dials}
}

func (e notifyEnv) entries(result string) float64 {
	return testutil.ToFloat64(e.m.NotifyEntries.WithLabelValues(result))
}

func (e notifyEnv) batches(result string) float64 {
	return testutil.ToFloat64(e.m.NotifyBatches.WithLabelValues(result))
}

var refA = notifyRef{gw: "gw-a", epoch: 1}

func TestNotifyBatchesBy256(t *testing.T) {
	g := &fakeGateway{}
	env := newNotifyEnv(t, notifyCfg(func(c *Config) { c.NotifyLinger = 2 * time.Second }), map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	for i := 0; i < 600; i++ {
		env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u" + strconv.Itoa(i), m: m})
	}
	waitFor(t, 5*time.Second, "600 entries", func() bool { return g.entryCount() == 600 })
	reqs := g.requests()
	if len(reqs) != 3 || len(reqs[0].Entries) != 256 || len(reqs[1].Entries) != 256 || len(reqs[2].Entries) != 88 {
		t.Fatalf("requests of %d: want 256, 256, 88", len(reqs))
	}
	i := 0
	for _, r := range reqs {
		if r.Gw.Gateway != "gw-a" || r.Gw.Epoch != 1 {
			t.Fatalf("gw %+v", r.Gw)
		}
		for _, e := range r.Entries {
			if e.ConnId != uint64(i) || e.Uid != "u"+strconv.Itoa(i) {
				t.Fatalf("entry %d out of order: %+v", i, e)
			}
			i++
		}
	}
	waitFor(t, time.Second, "metrics", func() bool { return env.entries("sent") == 600 })
	if env.batches("ok") != 3 || env.entries("queued") != 600 {
		t.Fatalf("batches ok %v, queued %v", env.batches("ok"), env.entries("queued"))
	}
}

func TestNotifyBatchByteCap(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) { c.NotifyLinger = 2 * time.Second })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g)})
	for i := 0; i < 100; i++ {
		env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u" + strconv.Itoa(i), m: mkMsg(int64(i), 1000)})
	}
	waitFor(t, 5*time.Second, "100 entries", func() bool { return g.entryCount() == 100 })
	reqs := g.requests()
	if len(reqs) < 2 {
		t.Fatalf("one request of 100 entries: the byte cap did not cut")
	}
	seen := map[uint64]int{}
	for _, r := range reqs {
		if s := proto.Size(r); s > cfg.NotifyBatchBytes+64 {
			t.Fatalf("request of %d bytes over the cap %d", s, cfg.NotifyBatchBytes)
		}
		for _, e := range r.Entries {
			seen[e.ConnId]++
		}
	}
	if len(seen) != 100 {
		t.Fatalf("%d distinct entries, want 100", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("entry %d arrived %d times", id, n)
		}
	}
}

func TestNotifyCarriedEntryIsSent(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) {
		c.NotifyBatchBytes, c.InlineMax = 4096, 2048
		c.NotifyLinger, c.NotifyIdle = 50*time.Millisecond, 100*time.Millisecond
	})
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g)})
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u1", m: mkMsg(1, 2500)})
	env.n.enqueue(refA, notifyEntry{connID: 2, uid: "u2", m: mkMsg(2, 2500)})
	waitFor(t, 2*time.Second, "both entries", func() bool { return g.entryCount() == 2 })
	if n := len(g.requests()); n != 2 {
		t.Fatalf("%d requests, want 2", n)
	}
	waitFor(t, time.Second, "sent", func() bool { return env.entries("sent") == 2 })
	// The carried entry must not let the target retire before it is sent;
	// afterwards idle retires it.
	waitFor(t, time.Second, "retire", func() bool { return env.n.targetCount() == 0 })

	env.n.enqueue(refA, notifyEntry{connID: 3, uid: "u3", m: mkMsg(3, 4000)})
	waitFor(t, 2*time.Second, "oversized entry", func() bool { return g.entryCount() == 3 })
}

func TestNotifyMessageOncePerBatch(t *testing.T) {
	g := &fakeGateway{}
	env := newNotifyEnv(t, notifyCfg(func(c *Config) { c.NotifyLinger = 2 * time.Second }), map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	for i := 0; i < 3; i++ {
		env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u", m: m})
	}
	waitFor(t, 5*time.Second, "request", func() bool { return len(g.requests()) == 1 })
	r := g.requests()[0]
	if len(r.Msgs) != 1 || len(r.Entries) != 3 {
		t.Fatalf("msgs %d entries %d", len(r.Msgs), len(r.Entries))
	}
	for _, e := range r.Entries {
		if e.Msg != 0 {
			t.Fatalf("entry msg index %d", e.Msg)
		}
	}
	if !proto.Equal(r.Msgs[0], m.pb) {
		t.Fatalf("msg %+v", r.Msgs[0])
	}
}

func TestNotifyLinger(t *testing.T) {
	g := &fakeGateway{}
	env := newNotifyEnv(t, notifyCfg(func(c *Config) { c.NotifyLinger = 500 * time.Millisecond }), map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u1", m: m})
	time.Sleep(20 * time.Millisecond)
	env.n.enqueue(refA, notifyEntry{connID: 2, uid: "u2", m: m})
	waitFor(t, 2*time.Second, "request", func() bool { return len(g.requests()) >= 1 })
	if r := g.requests(); len(r) != 1 || len(r[0].Entries) != 2 {
		t.Fatalf("requests %d, first with %d entries", len(r), len(r[0].Entries))
	}
}

func TestNotifyQueueFullDrops(t *testing.T) {
	g := &fakeGateway{block: make(chan struct{})}
	cfg := notifyCfg(func(c *Config) { c.NotifyQueue, c.NotifyBatch, c.NotifyTimeout = 4, 1, 30*time.Second })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	i := 0
	// One entry in flight, then four queued; further entries drop.
	waitFor(t, 5*time.Second, "a full queue", func() bool {
		i++
		env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u", m: m})
		return env.entries("dropped") >= 1 &&
			testutil.ToFloat64(env.m.NotifyQueueDepth.WithLabelValues("gw-a:1")) == 4
	})
	close(g.block)
	waitFor(t, 5*time.Second, "every accepted entry", func() bool {
		return float64(g.entryCount()) == env.entries("queued")
	})
}

func TestDeadGatewayDoesNotStallOthers(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) { c.NotifyTimeout = 300 * time.Millisecond })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": blackhole(t), "gw-b": startGateway(t, g)})
	m := mkMsg(1, 10)
	slow := func(f func()) {
		t.Helper()
		start := time.Now()
		f()
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Fatalf("enqueue took %v", d)
		}
	}
	for i := 0; i < 10; i++ {
		slow(func() { env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u", m: m}) })
	}
	slow(func() { env.n.enqueue(notifyRef{gw: "gw-b", epoch: 1}, notifyEntry{connID: 99, uid: "u", m: m}) })
	waitFor(t, time.Second, "gw-b delivery", func() bool { return g.entryCount() == 1 })
	waitFor(t, 3*time.Second, "failed batch", func() bool { return env.batches("error") >= 1 && env.entries("failed") >= 1 })
}

func TestIdleTargetIsRemoved(t *testing.T) {
	g := &fakeGateway{}
	env := newNotifyEnv(t, notifyCfg(func(c *Config) { c.NotifyIdle = 50 * time.Millisecond }), map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u", m: m})
	waitFor(t, 2*time.Second, "delivery", func() bool { return g.entryCount() == 1 })
	waitFor(t, time.Second, "retire", func() bool { return env.n.targetCount() == 0 })
	if n := testutil.CollectAndCount(env.m.NotifyQueueDepth); n != 0 {
		t.Fatalf("%d queue_depth series left", n)
	}
	env.n.enqueue(refA, notifyEntry{connID: 2, uid: "u", m: m})
	waitFor(t, 2*time.Second, "second delivery", func() bool { return g.entryCount() == 2 })
	if d := env.dials.Load(); d != 2 {
		t.Fatalf("%d dials, want 2", d)
	}
}

func TestNewEpochGetsItsOwnConnection(t *testing.T) {
	g := &fakeGateway{}
	env := newNotifyEnv(t, notifyCfg(nil), map[string]string{"gw-a": startGateway(t, g)})
	m := mkMsg(1, 10)
	env.n.enqueue(notifyRef{gw: "gw-a", epoch: 1}, notifyEntry{connID: 1, uid: "u", m: m})
	env.n.enqueue(notifyRef{gw: "gw-a", epoch: 2}, notifyEntry{connID: 2, uid: "u", m: m})
	if env.n.targetCount() != 2 || env.dials.Load() != 2 {
		t.Fatalf("targets %d dials %d, want 2 and 2", env.n.targetCount(), env.dials.Load())
	}
	waitFor(t, 2*time.Second, "both", func() bool { return g.entryCount() == 2 })
}

func TestNotifierCloseStops(t *testing.T) {
	g := &fakeGateway{block: make(chan struct{})}
	// The drain is bounded by NotifyLinger + NotifyTimeout (about 0.5s); the
	// RPC in flight is then cancelled.
	cfg := notifyCfg(func(c *Config) { c.NotifyTimeout = 500 * time.Millisecond })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g)})
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u", m: mkMsg(1, 10)})
	waitFor(t, 2*time.Second, "batch in flight", func() bool { return len(g.requests()) == 1 })
	done := make(chan struct{})
	go func() { env.n.close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not return within 2s")
	}
	before := env.entries("dropped")
	env.n.enqueue(refA, notifyEntry{connID: 2, uid: "u", m: mkMsg(1, 10)})
	if env.entries("dropped") != before+1 {
		t.Fatalf("dropped %v, want %v", env.entries("dropped"), before+1)
	}
}

func TestPodDNSDial(t *testing.T) {
	cc, err := PodDNSDial("%s.gw.svc:9100")("gw-0")
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	if got := cc.Target(); got != "dns:///gw-0.gw.svc:9100" {
		t.Fatalf("target %q", got)
	}
}

func TestNotifierCloseDrainsQueued(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) { c.NotifyLinger = time.Second })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g)})
	for i := range 3 {
		env.n.enqueue(refA, notifyEntry{connID: uint64(i), uid: "u", m: mkMsg(1, 10)})
	}
	start := time.Now()
	env.n.close()
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Fatalf("close took %v: it waited out the linger", d)
	}
	if g.entryCount() != 3 || env.entries("sent") != 3 || env.entries("dropped") != 0 {
		t.Fatalf("gateway entries %d, sent %v, dropped %v; want 3, 3, 0", g.entryCount(), env.entries("sent"), env.entries("dropped"))
	}
}

// FileDial reads the address file at each dial: no file or an unlisted
// gateway fails, and a changed file is seen at the next dial.
func TestFileDialReadsTheFileAtEachDial(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kick.json")
	dial := FileDial(path)
	if _, err := dial("gw-1"); err == nil || !strings.Contains(err.Error(), "gateway address file "+path) {
		t.Fatalf("dial without a file: %v, want an error naming the file", err)
	}
	if err := os.WriteFile(path, []byte(`{"gw-1":"127.0.0.1:1"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	cc, err := dial("gw-1")
	if err != nil {
		t.Fatal(err)
	}
	cc.Close()
	if _, err := dial("gw-2"); err == nil || !strings.Contains(err.Error(), "gateway address file "+path) {
		t.Fatalf("dial of an unlisted gateway: %v, want an error naming the file", err)
	}
	if err := os.WriteFile(path, []byte(`{"gw-2":"127.0.0.1:2"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if cc, err := dial("gw-2"); err != nil {
		t.Fatalf("after the file changed: %v", err)
	} else {
		cc.Close()
	}
}

// rpcCount is the sample count of NotifyRPCSeconds for one result.
func (e notifyEnv) rpcCount(t *testing.T, result string) uint64 {
	t.Helper()
	var m dto.Metric
	if err := e.m.NotifyRPCSeconds.WithLabelValues(result).(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

// 4a M5: every Notify call is timed, by result.
func TestNotifyRPCSecondsByResult(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) { c.NotifyTimeout = 300 * time.Millisecond })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g), "gw-b": blackhole(t)})
	m := mkMsg(1, 10)
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u", m: m})
	env.n.enqueue(notifyRef{gw: "gw-b", epoch: 1}, notifyEntry{connID: 2, uid: "u", m: m})
	waitFor(t, 3*time.Second, "one ok and one error call", func() bool {
		return env.rpcCount(t, "ok") == 1 && env.rpcCount(t, "error") >= 1
	})
}
