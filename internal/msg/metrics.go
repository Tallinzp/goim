package msg

import "github.com/prometheus/client_golang/prometheus"

// Metrics are msg's Prometheus metrics (spec: Observability, send side).
type Metrics struct {
	SendSeconds *prometheus.HistogramVec // phase: owner | store | total
	Sends       *prometheus.CounterVec   // code, e.g. OK, OWNER_MISSING
	Dedup       prometheus.Counter       // sends answered from an already stored message
	OwnerCache  *prometheus.CounterVec   // result: hit | miss
	Pulls       *prometheus.CounterVec   // code
	PullMsgs    prometheus.Histogram     // messages per OK pull
	RPCSeconds  *prometheus.HistogramVec // method, code (the server's interceptor)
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
	}
	reg.MustRegister(m.SendSeconds, m.Sends, m.Dedup, m.OwnerCache, m.Pulls, m.PullMsgs, m.RPCSeconds)
	return m
}
