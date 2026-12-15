package msg

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Tallinzp/goim/internal/msgstore"
)

// Metrics are msg's Prometheus metrics (spec: Observability, send side).
type Metrics struct {
	SendSeconds *prometheus.HistogramVec // phase: owner | store | total
	Sends       *prometheus.CounterVec   // code, e.g. OK, OWNER_MISSING
	Dedup       prometheus.Counter       // sends answered from an already stored message
	OwnerCache  *prometheus.CounterVec   // result: hit | miss
	Pulls       *prometheus.CounterVec   // code
	PullMsgs    prometheus.Histogram     // messages per OK pull
	RPCSeconds  *prometheus.HistogramVec // method, code (the server's interceptor)

	FanOuts       *prometheus.CounterVec // result: ok | deadline | error | skipped
	FanOutSeconds prometheus.Histogram   // members + write + mark
	MemberCache   *prometheus.CounterVec // result: hit | miss
	Repaired      *prometheus.CounterVec // result: ok | error | bad_body (an undecodable system body, fanned out as a user message)
	RepairBacklog prometheus.Gauge       // fanned:false messages, set each scan
	RepairOldest  prometheus.Gauge       // now − the oldest unfanned ts; 0: none

	Syncs       *prometheus.CounterVec // code
	SyncEntries prometheus.Histogram   // entries per OK sync (0: an empty response)
	Reads       *prometheus.CounterVec // code
	Groups      *prometheus.CounterVec // op: create | add | leave | remove | unknown; code

	NotifyEntries      *prometheus.CounterVec   // result: queued | dropped | sent | failed
	NotifyBatches      *prometheus.CounterVec   // result: ok | error
	NotifyBatchEntries prometheus.Histogram     // entries per Notify batch
	NotifyRPCSeconds   *prometheus.HistogramVec // result: ok | error; the Notify call alone
	NotifyQueueDepth   *prometheus.GaugeVec     // target: gw:epoch, deleted when the target retires

	TxnRetries  *prometheus.CounterVec // op: send | group; cause (msgstore.Retry*): transaction runs after the first
	UconvWrites *prometheus.CounterVec // op: fanout | change | read; documents written

	NotifySeconds    prometheus.Histogram   // sess reads + enqueue, per message
	NotifyMsgs       *prometheus.CounterVec // result: inline | plain | skipped
	NotifySessErrors prometheus.Counter     // uids whose HGETALL failed
}

// NewMetrics registers msg's metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	const ns = "goim_msg"
	m := &Metrics{
		SendSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: ns, Name: "send_seconds",
			Help: "Send latency by phase.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}, []string{"phase"}),
		Sends: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "sends_total",
			Help: "Sends by result code."}, []string{"code"}),
		Dedup: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "dedup_total",
			Help: "Sends whose cmid was already stored."}),
		OwnerCache: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "owner_cache_total",
			Help: "Ownership cache lookups."}, []string{"result"}),
		Pulls: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "pulls_total",
			Help: "Pulls by result code."}, []string{"code"}),
		PullMsgs: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "pull_msgs",
			Help: "Messages per OK pull.", Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100}}),
		RPCSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: ns, Name: "rpc_seconds",
			Help: "Msg RPC latency.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}, []string{"method", "code"}),
		FanOuts: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "fanouts_total",
			Help: "Fan-outs after a send by result."}, []string{"result"}),
		FanOutSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "fanout_seconds",
			Help: "Fan-out latency: members, uconv write, mark.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}),
		MemberCache: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "member_cache_total",
			Help: "Group member list cache lookups."}, []string{"result"}),
		Repaired: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "repaired_total",
			Help: "Fan-outs Repair redid by result."}, []string{"result"}),
		RepairBacklog: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "repair_backlog",
			Help: "Messages not fanned out yet."}),
		RepairOldest: prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: "repair_oldest_seconds",
			Help: "Age of the oldest message not fanned out yet; 0: none."}),
		Syncs: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "syncs_total",
			Help: "Syncs by result code."}, []string{"code"}),
		SyncEntries: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "sync_entries",
			Help: "Index entries per OK sync.", Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 512}}),
		Reads: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "reads_total",
			Help: "Read position updates by result code."}, []string{"code"}),
		Groups: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "groups_total",
			Help: "Group membership requests by op and result code."}, []string{"op", "code"}),
		NotifyEntries: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "notify_entries_total",
			Help: "Notify entries by result."}, []string{"result"}),
		NotifyBatches: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "notify_batches_total",
			Help: "Notify batches by result."}, []string{"result"}),
		NotifyRPCSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: ns, Name: "notify_rpc_seconds",
			Help: "Gateway Notify call latency by result.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}, []string{"result"}),
		NotifyBatchEntries: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "notify_batch_entries",
			Help: "Entries per Notify batch.", Buckets: []float64{1, 2, 5, 10, 20, 50, 100, 256}}),
		NotifyQueueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: ns, Name: "notify_queue_depth",
			Help: "Entries queued per notify target."}, []string{"target"}),
		TxnRetries: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "txn_retries_total",
			Help: "Transaction runs after the first, by operation and cause."}, []string{"op", "cause"}),
		UconvWrites: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "uconv_writes_total",
			Help: "uconv documents written, by operation."}, []string{"op"}),
		NotifySeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: "notify_seconds",
			Help: "Notify step latency: sess reads and enqueue, per message.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}),
		NotifyMsgs: prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: "notify_msgs_total",
			Help: "Messages through the notify step by result."}, []string{"result"}),
		NotifySessErrors: prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: "notify_sess_errors_total",
			Help: "Users whose session read failed in the notify step."}),
	}
	reg.MustRegister(m.SendSeconds, m.Sends, m.Dedup, m.OwnerCache, m.Pulls, m.PullMsgs, m.RPCSeconds,
		m.FanOuts, m.FanOutSeconds, m.MemberCache, m.Repaired, m.RepairBacklog, m.RepairOldest,
		m.Syncs, m.SyncEntries, m.Reads, m.Groups, m.NotifyEntries, m.NotifyBatches, m.NotifyRPCSeconds, m.NotifyBatchEntries, m.NotifyQueueDepth,
		m.NotifySeconds, m.NotifyMsgs, m.NotifySessErrors, m.TxnRetries, m.UconvWrites)
	for _, op := range msgstore.RetryOps {
		for _, cause := range msgstore.RetryCauses {
			m.TxnRetries.WithLabelValues(op, cause)
		}
	}
	return m
}

// TxnRetry counts one transaction run after the first; it is msgstore's
// Config.OnRetry.
func (m *Metrics) TxnRetry(op, cause string) { m.TxnRetries.WithLabelValues(op, cause).Inc() }
