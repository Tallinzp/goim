package msg

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	pb "github.com/Tallinzp/goim/api/internalpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// DialFunc opens a client connection to a gateway pod by name. It must not
// block (grpc.NewClient connects lazily).
type DialFunc func(gw string) (*grpc.ClientConn, error)

// PodDNSDial dials gateways by StatefulSet pod DNS through addrFormat.
func PodDNSDial(addrFormat string) DialFunc {
	return func(gw string) (*grpc.ClientConn, error) {
		return grpc.NewClient("dns:///"+fmt.Sprintf(addrFormat, gw),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
}

// FileDial dials gateways by the address a JSON file ({"gw-0":
// "127.0.0.1:17101", ...}) maps their id to, read again at every dial: the
// local stand-in for pod DNS (stack.sh, make deploy), with the semantics of
// logic.FileDial. A new epoch of a gateway dials again, so a restart may
// move its address.
func FileDial(path string) DialFunc {
	return func(gw string) (*grpc.ClientConn, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("gateway address file %s: %w", path, err)
		}
		var addrs map[string]string
		if err := json.Unmarshal(b, &addrs); err != nil {
			return nil, fmt.Errorf("gateway address file %s: %w", path, err)
		}
		addr, ok := addrs[gw]
		if !ok {
			return nil, fmt.Errorf("gateway address file %s: no gateway %q", path, gw)
		}
		return grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
}

// notifyRef names one gateway process: a pod and its epoch.
type notifyRef struct {
	gw    string
	epoch uint64
}

// notifyMsg is one message as every entry of it shares it; size is an upper
// bound of its encoded NotifyMsg plus 8 bytes of framing.
type notifyMsg struct {
	pb   *pb.NotifyMsg
	size int
}

type notifyEntry struct {
	connID uint64
	uid    string
	m      *notifyMsg
}

// maxLoggedNotifyErrs bounds the distinct errors logged per target.
const maxLoggedNotifyErrs = 8

// notifier batches notify entries per gateway process and sends them with
// Gateway.Notify. Each target gw|epoch has a bounded queue, its own
// connection and one sender goroutine. Notify is best effort: a full queue,
// a failed dial or a failed RPC drops the entries; devices catch up by sync.
type notifier struct {
	cfg  Config
	m    *Metrics
	dial DialFunc

	ctx    context.Context // cancelled by close after the drain: stops RPCs in flight
	cancel context.CancelFunc
	drain  chan struct{} // closed by close: senders send what is queued, then stop

	mu      sync.Mutex
	targets map[notifyRef]*notifyTarget
	closed  bool
	wg      sync.WaitGroup
}

type notifyTarget struct {
	ref    notifyRef
	label  string
	q      chan notifyEntry
	cc     *grpc.ClientConn // this epoch's own connection
	client pb.GatewayClient
	errs   map[string]bool // errors already logged; the sender's only
}

func newNotifier(cfg Config, m *Metrics, dial DialFunc) *notifier {
	ctx, cancel := context.WithCancel(context.Background())
	return &notifier{cfg: cfg, m: m, dial: dial, ctx: ctx, cancel: cancel, drain: make(chan struct{}),
		targets: map[notifyRef]*notifyTarget{}}
}

// enqueue never blocks: a full queue, a failed dial or a closed notifier drops.
func (n *notifier) enqueue(ref notifyRef, e notifyEntry) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		n.m.NotifyEntries.WithLabelValues("dropped").Inc()
		return
	}
	t, err := n.targetLocked(ref)
	if err != nil {
		n.mu.Unlock()
		slog.Warn("notify: dial failed", "gw", ref.gw, "epoch", ref.epoch, "err", err)
		n.m.NotifyEntries.WithLabelValues("dropped").Inc()
		return
	}
	select {
	case t.q <- e:
		n.m.NotifyQueueDepth.WithLabelValues(t.label).Set(float64(len(t.q)))
		n.mu.Unlock()
		n.m.NotifyEntries.WithLabelValues("queued").Inc()
	default:
		n.mu.Unlock()
		n.m.NotifyEntries.WithLabelValues("dropped").Inc()
	}
}

// targetLocked returns ref's target, creating it and its sender if needed.
// One connection per epoch: a pod that restarts under the same name gets a
// fresh dial for its new epoch.
func (n *notifier) targetLocked(ref notifyRef) (*notifyTarget, error) {
	if t, ok := n.targets[ref]; ok {
		return t, nil
	}
	cc, err := n.dial(ref.gw)
	if err != nil {
		return nil, err
	}
	t := &notifyTarget{ref: ref, label: ref.gw + ":" + strconv.FormatUint(ref.epoch, 10),
		q: make(chan notifyEntry, n.cfg.NotifyQueue), cc: cc, client: pb.NewGatewayClient(cc), errs: map[string]bool{}}
	n.targets[ref] = t
	n.wg.Add(1)
	go n.send(t)
	return t, nil
}

// setDepth updates t's gauge; under mu so it cannot overwrite a newer value.
func (n *notifier) setDepth(t *notifyTarget) {
	n.mu.Lock()
	n.m.NotifyQueueDepth.WithLabelValues(t.label).Set(float64(len(t.q)))
	n.mu.Unlock()
}

// send is t's one sender: it forms batches and sends them one at a time.
func (n *notifier) send(t *notifyTarget) {
	defer n.wg.Done()
	var carried *notifyEntry // an entry that did not fit the last batch
	idle := time.NewTimer(n.cfg.NotifyIdle)
	defer idle.Stop()
	for {
		var first notifyEntry
		if carried != nil {
			first, carried = *carried, nil
		} else {
			select {
			case first = <-t.q:
				n.setDepth(t)
			case <-idle.C:
				if n.retire(t) {
					return
				}
				idle.Reset(n.cfg.NotifyIdle)
				continue
			case <-n.drain:
				if len(t.q) == 0 { // no enqueue runs after drain is closed
					return
				}
				continue
			case <-n.ctx.Done():
				return
			}
		}
		batch := []notifyEntry{first}
		bytes := entryBytes(first) + first.m.size
		seen := map[*notifyMsg]bool{first.m: true}
		linger := time.NewTimer(n.cfg.NotifyLinger)
	fill:
		for len(batch) < n.cfg.NotifyBatch {
			select {
			case e := <-t.q:
				n.setDepth(t)
				cost := entryBytes(e)
				if !seen[e.m] {
					cost += e.m.size
				}
				if bytes+cost > n.cfg.NotifyBatchBytes {
					carried = &e
					break fill
				}
				bytes += cost
				seen[e.m] = true
				batch = append(batch, e)
			case <-linger.C:
				break fill
			case <-n.drain: // do not wait out the linger
				if len(t.q) == 0 {
					break fill
				}
			case <-n.ctx.Done():
				linger.Stop()
				n.m.NotifyEntries.WithLabelValues("dropped").Add(float64(len(batch)))
				return
			}
		}
		linger.Stop()
		n.flush(t, batch)
		idle.Reset(n.cfg.NotifyIdle)
	}
}

// entryBytes is an upper bound of one encoded NotifyEntry plus framing.
func entryBytes(e notifyEntry) int { return 8 + len(e.uid) + 8 }

// flush sends one batch; each message travels once.
func (n *notifier) flush(t *notifyTarget, batch []notifyEntry) {
	req := &pb.NotifyRequest{Gw: &pb.GatewayRef{Gateway: t.ref.gw, Epoch: t.ref.epoch},
		Entries: make([]*pb.NotifyEntry, len(batch))}
	idx := map[*notifyMsg]uint32{}
	for i, e := range batch {
		j, ok := idx[e.m]
		if !ok {
			j = uint32(len(req.Msgs))
			idx[e.m] = j
			req.Msgs = append(req.Msgs, e.m.pb)
		}
		req.Entries[i] = &pb.NotifyEntry{ConnId: e.connID, Uid: e.uid, Msg: j}
	}
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.NotifyTimeout)
	start := time.Now()
	_, err := t.client.Notify(ctx, req)
	cancel()
	result := "ok"
	if err != nil {
		result = "error"
	}
	n.m.NotifyRPCSeconds.WithLabelValues(result).Observe(time.Since(start).Seconds())
	n.m.NotifyBatchEntries.Observe(float64(len(batch)))
	if err == nil {
		n.m.NotifyBatches.WithLabelValues("ok").Inc()
		n.m.NotifyEntries.WithLabelValues("sent").Add(float64(len(batch)))
		return
	}
	n.m.NotifyBatches.WithLabelValues("error").Inc()
	n.m.NotifyEntries.WithLabelValues("failed").Add(float64(len(batch)))
	msg := status.Code(err).String() + ": " + status.Convert(err).Message()
	if !t.errs[msg] && len(t.errs) < maxLoggedNotifyErrs {
		t.errs[msg] = true
		slog.Warn("notify: batch failed", "gw", t.ref.gw, "epoch", t.ref.epoch, "entries", len(batch), "err", msg)
	}
}

// retire removes an idle target unless work arrived meanwhile.
func (n *notifier) retire(t *notifyTarget) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(t.q) > 0 {
		return false
	}
	delete(n.targets, t.ref)
	n.m.NotifyQueueDepth.DeleteLabelValues(t.label)
	t.cc.Close()
	return true
}

// close makes later enqueues drop, lets the senders send what is queued for
// at most NotifyLinger + NotifyTimeout, then stops them (an RPC in flight is
// cancelled) and closes every connection; entries still queued are dropped.
func (n *notifier) close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	close(n.drain)
	n.mu.Unlock()
	done := make(chan struct{})
	go func() { n.wg.Wait(); close(done) }()
	t := time.NewTimer(n.cfg.NotifyLinger + n.cfg.NotifyTimeout)
	select {
	case <-done:
	case <-t.C:
	}
	t.Stop()
	n.cancel()
	<-done
	n.mu.Lock()
	defer n.mu.Unlock()
	for ref, t := range n.targets {
		if d := len(t.q); d > 0 {
			n.m.NotifyEntries.WithLabelValues("dropped").Add(float64(d))
		}
		n.m.NotifyQueueDepth.DeleteLabelValues(t.label)
		t.cc.Close()
		delete(n.targets, ref)
	}
}

// targetCount is for tests.
func (n *notifier) targetCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.targets)
}
