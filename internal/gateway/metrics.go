package gateway

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Admission reject reasons (spec: Observability). The last three are the
// TCP transport's, passed to Reject before the Noise handshake.
const (
	RejectAtCapacity       = "at_capacity"
	RejectPendingMem       = "pending_mem"
	RejectDraining         = "draining"
	RejectLoginQueue       = "login_queue"
	RejectHandshakeTimeout = "handshake_timeout"
	RejectAuthTimeout      = "auth_timeout"
	RejectHandshakeRate    = "handshake_rate"
	RejectBadVersion       = "bad_version"
	RejectNoiseUnknownKey  = "noise_unknown_key"
)

// Metrics are the gateway core's Prometheus metrics (spec: Observability).
// Connection skew (max / mean ONLINE per gateway) is computed in Prometheus
// from Conns{state="online"}.
type Metrics struct {
	Conns          *prometheus.GaugeVec   // state: handshake | auth_pending | online
	AwaitingLogout prometheus.Gauge       // closed connections still tracked
	Tracked        prometheus.Gauge       // every table entry
	Rejects        *prometheus.CounterVec // reason
	Closes         *prometheus.CounterVec // reason: client | heartbeat | kick | not_owner | logout | protocol | drain

	Logins       *prometheus.CounterVec // result
	LoginQueue   prometheus.Gauge       // Logins waiting for or inside a Login RPC
	LoginSeconds prometheus.Histogram   // LoginResp sent − recv_ms
	// The slowlogic tail diagnostic (#115): an entry's wait split at
	// the Login RPC's send.
	LoginQueueSeconds prometheus.Histogram // send − recv_ms, per entry sent: queue + token wait
	LoginLogicSeconds prometheus.Histogram // definitive reply − send, per entry
	ReloginSeconds    *prometheus.HistogramVec

	Logouts *prometheus.CounterVec // result: done | retried | dropped
	Kicks   *prometheus.CounterVec // result: closed | pending | ignored

	LeaseCalls *prometheus.CounterVec // result: live | missing | error

	Passes            *prometheus.CounterVec // pace, result: done | cancelled | incomplete
	PassSeconds       *prometheus.HistogramVec
	ReconcileEntries  *prometheus.CounterVec // result: written | unchanged | refused | not_owner | no_reply
	ReconcileNotOwner *prometheus.CounterVec // reason
	Requeued          prometheus.Counter
	RequeueLimit      prometheus.Counter
	ReconcileEnds     *prometheus.CounterVec // result: ok | retried | dropped
	EndDeleted        prometheus.Counter
	EndTracked        prometheus.Gauge // tracked_conn_ids of the last ReconcileEnd

	Notifies    *prometheus.CounterVec // result: inline | plain | stripped | unknown | ignored | bad
	NotifyDelay prometheus.Histogram   // frame write minus NotifyMsg.ts (ts > 0 only; negative observed as 0)

	MsgRequests *prometheus.CounterVec // cmd: send | pull | sync | read | group; result: ok | bad_request | unavailable | dropped
	MsgBusy     *prometheus.CounterVec // limit: inflight | pull

	MissingReconciles *prometheus.CounterVec // result: sent | coalesced | dropped | skipped

	Limits  *prometheus.GaugeVec // limit: nofile | nf_conntrack_max
	Ready   prometheus.Gauge
	RPCSecs *prometheus.HistogramVec // method, code
}

// NewMetrics registers every metric on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	const ns = "goim_gateway"
	cv := func(name, help string, labels ...string) *prometheus.CounterVec {
		v := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Name: name, Help: help}, labels)
		reg.MustRegister(v)
		return v
	}
	c := func(name, help string) prometheus.Counter {
		v := prometheus.NewCounter(prometheus.CounterOpts{Namespace: ns, Name: name, Help: help})
		reg.MustRegister(v)
		return v
	}
	gv := func(name, help string, labels ...string) *prometheus.GaugeVec {
		v := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: ns, Name: name, Help: help}, labels)
		reg.MustRegister(v)
		return v
	}
	g := func(name, help string) prometheus.Gauge {
		v := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: ns, Name: name, Help: help})
		reg.MustRegister(v)
		return v
	}
	hv := func(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
		v := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: ns, Name: name, Help: help, Buckets: buckets}, labels)
		reg.MustRegister(v)
		return v
	}
	h := func(name, help string, buckets []float64) prometheus.Histogram {
		v := prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: ns, Name: name, Help: help, Buckets: buckets})
		reg.MustRegister(v)
		return v
	}
	lat := prometheus.ExponentialBuckets(0.0005, 2, 16) // 0.5ms … ~16s
	m := &Metrics{
		Conns:          gv("connections", "Open connections by state.", "state"),
		AwaitingLogout: g("awaiting_logout", "Closed connections still tracked: their fenced Logout is pending."),
		Tracked:        g("tracked", "Connection table entries (the tracked set)."),
		Rejects:        cv("admission_rejects_total", "Connections rejected or closed by admission control.", "reason"),
		Closes:         cv("closes_total", "Connections the gateway closed, by reason.", "reason"),

		Logins:       cv("logins_total", "Logins by result, as the client sees it.", "result"),
		LoginQueue:   g("login_queue", "Logins waiting for or inside a Login RPC."),
		LoginSeconds: h("login_seconds", "LoginResp sent minus recv_ms.", lat),
		LoginQueueSeconds: h("login_queue_wait_seconds", "A Login entry's wait in the gateway, its RPC's send minus recv_ms: the batcher's queue and the wait for inflight tokens.",
			prometheus.LinearBuckets(0.25, 0.25, 28)),
		LoginLogicSeconds: h("login_logic_wait_seconds", "A Login entry's wait inside its RPC: the definitive reply minus the send.",
			prometheus.LinearBuckets(0.25, 0.25, 28)),
		ReloginSeconds: hv("relogin_seconds", "offline_ms + (login OK − recv_ms).",
			prometheus.LinearBuckets(0, 2.5, 25), "reconnect_reason"),

		Logouts: cv("logouts_total", "Fenced Logout entries by result.", "result"),
		Kicks:   cv("kicks_total", "Kick RPCs received, by what they did.", "result"),

		LeaseCalls: cv("lease_calls_total", "GatewayLease calls by result.", "result"),

		Passes: cv("reconcile_passes_total", "Reconcile passes by pace and result.", "pace", "result"),
		PassSeconds: hv("reconcile_pass_seconds", "Reconcile pass duration (cycle), by pace.",
			prometheus.ExponentialBuckets(1, 2, 12), "pace"),
		ReconcileEntries:  cv("reconcile_entries_total", "Reconcile entries by result.", "result"),
		ReconcileNotOwner: cv("reconcile_not_owner_total", "not_owner entries by reason.", "reason"),
		Requeued:          c("reconcile_requeued_total", "refused entries put back on the pass queue."),
		RequeueLimit:      c("reconcile_requeue_limit_total", "refused entries dropped at the re-queue limit."),
		ReconcileEnds:     cv("reconcile_end_total", "ReconcileEnd attempts by result.", "result"),
		EndDeleted:        c("reconcile_end_deleted_total", "Fields deleted by this gateway's ReconcileEnds."),
		EndTracked:        g("reconcile_end_tracked", "tracked_conn_ids in the last ReconcileEnd."),

		Notifies:    cv("notifies_total", "NOTIFY entries by result: inline, plain or stripped (a frame sent), or unknown, ignored or bad (none).", "result"),
		NotifyDelay: h("notify_delay_seconds", "NOTIFY frame write minus the message's ts.", prometheus.ExponentialBuckets(0.001, 2, 14)),
		MsgRequests: cv("msg_requests_total", "SEND, PULL, SYNC, READ and GROUP_* forwarded to msg, by result (ok: msg answered, whatever its code).", "cmd", "result"),
		MsgBusy:     cv("msg_busy_total", "SEND, PULL, SYNC, READ and GROUP_* refused with Busy, by the in-flight limit hit.", "limit"),

		MissingReconciles: cv("owner_missing_reconciles_total", "One-entry Reconcile chunks after OWNER_MISSING, by result.", "result"),

		Limits:  gv("limit", "Limits read by the startup self-check.", "limit"),
		Ready:   g("ready", "1 while the gateway reports Ready."),
		RPCSecs: hv("rpc_seconds", "Gateway → Logic and msg RPC latency.", lat, "method", "code"),
	}
	// Every reject reason is exported from the start, at 0: "no reject" must
	// read 0, not "no sample" (P6b2a-b1I-2: Tier 2 checks a storm's rejects).
	for _, r := range []string{RejectAtCapacity, RejectPendingMem, RejectDraining, RejectLoginQueue,
		RejectHandshakeTimeout, RejectAuthTimeout, RejectHandshakeRate, RejectBadVersion, RejectNoiseUnknownKey} {
		m.Rejects.WithLabelValues(r)
	}
	return m
}
