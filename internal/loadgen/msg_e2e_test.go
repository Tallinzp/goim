package loadgen

import (
	"testing"
	"time"

	"github.com/Tallinzp/goim/internal/sdk"
	"github.com/prometheus/client_golang/prometheus"
)

// The messaging end-to-end tests add msg on a real MongoDB to the stack
// (startStackWith). They run under make test-mongo-local and make
// test-local, and skip under make test.

// msgRunner is a messaging run of 6 clients on env: groups of 3 (2
// groups), half the sends one-to-one, one send every 300ms. Rate 1000
// starts every client before any message exists (timed_before_start 0).
// Catch-ups and the start-up re-pull run within 1s.
func msgRunner(t *testing.T, env Env, prefix string) *Runner {
	t.Helper()
	r, err := New(Config{Mode: "sdk", Clients: 6, Rate: 1000, UIDPrefix: prefix,
		SendEvery: 300 * time.Millisecond, One2One: 0.5, GroupSize: 3, BodyBytes: 100}, env)
	if err != nil {
		t.Fatal(err)
	}
	r.cfg.windows = sdk.DefaultWindows()
	r.cfg.windows.Storm = sdk.Window{Lo: 0, Hi: time.Second}
	return r
}

// sends reads SendsOK[kind] (0 before the first send).
func sends(r *Runner, kind string) int64 {
	if m := r.Stats().Messaging; m != nil {
		return m.SendsOK[kind]
	}
	return 0
}

// histCount is the sample count of histogram name{label=value} in reg.
func histCount(t *testing.T, reg *prometheus.Registry, name, label, value string) uint64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}

// 6 clients, one gateway, -group-size 3 (2 groups), -one2one 0.5,
// -send-every 300ms: messages flow both ways, are timed, and the end check
// finds no gap.
func TestE2EMessagingSendsAndMeasures(t *testing.T) {
	env, _, reg := startStackWith(t, 1, true)
	r := msgRunner(t, env, "m1")
	stop := run(r)
	defer stop()
	// Both groups too: under -race the gateway's handshake limit closes some
	// first logins, and a creator retrying for up to 1.5s could still be
	// before its create when the other block reaches the sends.
	waitFor(t, "6 one-to-one and 6 group sends, 2 groups", 30*time.Second, func() bool {
		m := r.Stats().Messaging
		return m != nil && m.SendsOK["one2one"] >= 6 && m.SendsOK["group"] >= 6 && m.GroupsCreated == 2
	})
	r.Finish(20 * time.Second)
	m := r.Stats().Messaging
	t.Logf("logins failed %v sends_ok %v received %v pulls %v skipped %v end %+v inline %+v pulled %+v catchup %+v",
		r.Stats().Failed, m.SendsOK, m.Received, m.Pulls, m.Skipped, m.End, m.Inline, m.Pulled, m.Catchup)
	if m.GroupsCreated != 2 || len(m.GroupsFailed) != 0 || len(m.SendsFailed) != 0 {
		t.Fatalf("groups %d, groups failed %v, sends failed %v: want 2 groups, no failure",
			m.GroupsCreated, m.GroupsFailed, m.SendsFailed)
	}
	if m.Received["inline"] == 0 || m.Inline.N == 0 || m.Duplicates != 0 || m.TimedBeforeStart != 0 {
		t.Fatalf("received %v, inline %+v, duplicates %d, timed before start %d",
			m.Received, m.Inline, m.Duplicates, m.TimedBeforeStart)
	}
	if e := m.End; !e.Done || e.Clients != 6 || e.Unsynced != 0 || e.GapMsgs != 0 {
		t.Fatalf("end check %+v: want done, 6 clients, none unsynced, no gap", e)
	}
	var sum int64
	for _, n := range m.Pulls {
		sum += n
	}
	if sum != m.Pulls["notify"]+m.Pulls["send"]+m.Pulls["catchup"] {
		t.Fatalf("pulls %v: a cause other than notify, send, catchup", m.Pulls)
	}
	if n := histCount(t, reg, "goim_msg_notify_rpc_seconds", "result", "ok"); n == 0 {
		t.Fatal("goim_msg_notify_rpc_seconds{result=ok} has no sample")
	}
}

// Review Focus 2 and 4b minor 10: a second run with the same uid prefix
// re-pulls the first run's history, does not time it, and reuses the groups.
func TestE2EMessagingRestartRepullsAndReusesGroups(t *testing.T) {
	env, _, _ := startStackWith(t, 1, true)
	r1 := msgRunner(t, env, "m1")
	stop1 := run(r1)
	waitFor(t, "run 1's first send", 20*time.Second, func() bool { return sends(r1, "one2one")+sends(r1, "group") > 0 })
	time.Sleep(3 * time.Second)
	waitFor(t, "run 1: 2 groups", 30*time.Second, func() bool { m := r1.Stats().Messaging; return m != nil && m.GroupsCreated == 2 })
	r1.Finish(20 * time.Second)
	stop1()
	if m := r1.Stats().Messaging; m.GroupsCreated != 2 || m.End.GapMsgs != 0 {
		t.Fatalf("run 1: groups %d, end %+v", m.GroupsCreated, m.End)
	}

	r2 := msgRunner(t, env, "m1")
	stop2 := run(r2)
	defer stop2()
	waitFor(t, "3 group sends in run 2", 20*time.Second, func() bool { return sends(r2, "group") >= 3 })
	r2.Finish(20 * time.Second)
	m := r2.Stats().Messaging
	t.Logf("run 2: sends_ok %v received %v pulls %v repull msgs %d pulls %d end %+v",
		m.SendsOK, m.Received, m.Pulls, m.RepullMsgs, m.RepullPulls, m.End)
	if m.RepullMsgs == 0 || m.RepullPulls == 0 || m.TimedBeforeStart != 0 {
		t.Fatalf("repull msgs %d, repull pulls %d, timed before start %d: want history re-pulled, not timed",
			m.RepullMsgs, m.RepullPulls, m.TimedBeforeStart)
	}
	if m.GroupsCreated != 0 || m.Duplicates != 0 || m.End.GapMsgs != 0 || m.End.Unsynced != 0 {
		t.Fatalf("groups created %d, duplicates %d, end %+v: want the groups reused, no duplicate, no gap",
			m.GroupsCreated, m.Duplicates, m.End)
	}
}
