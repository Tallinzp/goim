package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

func notify(t *testing.T, kc pb.GatewayClient, gw string, epoch uint64, msgs []*pb.NotifyMsg, entries []*pb.NotifyEntry) {
	t.Helper()
	if _, err := kc.Notify(context.Background(), &pb.NotifyRequest{
		Gw: &pb.GatewayRef{Gateway: gw, Epoch: epoch}, Msgs: msgs, Entries: entries}); err != nil {
		t.Fatal(err)
	}
}

func notifies(l *live, result string) float64 {
	return testutil.ToFloat64(l.g.m.Notifies.WithLabelValues(result))
}

func delayCountSum(t *testing.T, h prometheus.Histogram) (uint64, float64) {
	t.Helper()
	var m dto.Metric
	if err := h.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
}

// notifyFrames decodes every NOTIFY frame k has received.
func notifyFrames(t *testing.T, k *fakeLink) []*clientpb.Notify {
	t.Helper()
	var out []*clientpb.Notify
	for _, f := range k.sent() {
		if f.cmd != clientpb.Cmd_CMD_NOTIFY {
			continue
		}
		if f.reqID != 0 {
			t.Fatalf("NOTIFY req_id %d", f.reqID)
		}
		var n clientpb.Notify
		if err := proto.Unmarshal(f.body, &n); err != nil {
			t.Fatal(err)
		}
		out = append(out, &n)
	}
	return out
}

func TestNotifyInlineAndPlainFrames(t *testing.T) {
	l := newLive(t, nil)
	kc := l.kickClient(t)
	k1, k2 := l.loginLive(t, 0, "u1"), l.loginLive(t, 1, "u2")
	now := time.Now().UnixMilli()
	msgs := []*pb.NotifyMsg{
		{Conv: "c", Seq: 5, Ts: now, Msg: &clientpb.Message{Seq: 5, From: "u9", Body: []byte("hi")}},
		{Conv: "c", Seq: 6},
	}
	notify(t, kc, "gw-1", 0xE1, msgs, []*pb.NotifyEntry{{ConnId: k1.c.id, Uid: "u1", Msg: 0}, {ConnId: k2.c.id, Uid: "u2", Msg: 1}})
	waitFor(t, "both frames", func() bool { return len(notifyFrames(t, k1)) == 1 && len(notifyFrames(t, k2)) == 1 })
	n1, n2 := notifyFrames(t, k1)[0], notifyFrames(t, k2)[0]
	if n1.Conv != "c" || n1.Seq != 5 || n1.Msg.GetBody() == nil || string(n1.Msg.Body) != "hi" || n1.Msg.Seq != 5 {
		t.Fatalf("u1: %v", n1)
	}
	if n2.Conv != "c" || n2.Seq != 6 || n2.Msg != nil {
		t.Fatalf("u2: %v", n2)
	}
	if notifies(l, "inline") != 1 || notifies(l, "plain") != 1 {
		t.Fatalf("inline %v plain %v", notifies(l, "inline"), notifies(l, "plain"))
	}
	if c, _ := delayCountSum(t, l.g.m.NotifyDelay); c != 1 {
		t.Fatalf("delay count %d, want 1", c)
	}
	// A ts in the future is observed as 0.
	_, sum := delayCountSum(t, l.g.m.NotifyDelay)
	future := &pb.NotifyMsg{Conv: "c", Seq: 7, Ts: time.Now().Add(10 * time.Second).UnixMilli()}
	notify(t, kc, "gw-1", 0xE1, []*pb.NotifyMsg{future}, []*pb.NotifyEntry{{ConnId: k1.c.id, Uid: "u1", Msg: 0}})
	waitFor(t, "third frame", func() bool { return len(notifyFrames(t, k1)) == 2 })
	if c, s := delayCountSum(t, l.g.m.NotifyDelay); c != 2 || s != sum {
		t.Fatalf("future ts: count %d (want 2), sum %v (want %v)", c, s, sum)
	}
}

func TestNotifySkipsUnknownOrMismatched(t *testing.T) {
	l := newLive(t, nil)
	kc := l.kickClient(t)
	k1 := l.loginLive(t, 0, "u1")
	kc2 := l.loginLive(t, 1, "u2")
	kClosed := l.loginLive(t, 0, "u3")
	pending := l.authed(1) // AUTH_PENDING: no Login sent
	kClosed.clientClose()
	waitFor(t, "closed", func() bool { return onLoop(kClosed, func(c *Conn) bool { return c.state == stateClosed }) })
	msgs := []*pb.NotifyMsg{{Conv: "c", Seq: 1}}
	notify(t, kc, "gw-1", 0xE1, msgs, []*pb.NotifyEntry{
		{ConnId: k1.c.id, Uid: "other"},
		{ConnId: k1.c.id + 1000, Uid: "u1"},
		{ConnId: kClosed.c.id, Uid: "u3"},
		{ConnId: pending.c.id, Uid: "x"},
	})
	waitFor(t, "unknown 4", func() bool { return notifies(l, "unknown") == 4 })
	notify(t, kc, "gw-1", 0xE2, msgs, []*pb.NotifyEntry{{ConnId: k1.c.id, Uid: "u1"}})
	notify(t, kc, "gw-1", 0xE1, msgs, []*pb.NotifyEntry{{ConnId: k1.c.id, Uid: "u1", Msg: 3}})
	l.sync()
	if notifies(l, "ignored") != 1 || notifies(l, "bad") != 1 {
		t.Fatalf("ignored %v bad %v", notifies(l, "ignored"), notifies(l, "bad"))
	}
	for _, k := range []*fakeLink{k1, kc2, kClosed, pending} {
		if k.last(t, clientpb.Cmd_CMD_NOTIFY, nil) {
			t.Fatal("a NOTIFY was sent")
		}
	}
}

func TestNotifyStripsAboveHalfTheCap(t *testing.T) {
	l := startLive(t, nil, func(g *Gateway, _ *fakeLogic) { g.SetMaxOutbound(2000) })
	kc := l.kickClient(t)
	k := l.loginLive(t, 0, "u1")
	msgs := []*pb.NotifyMsg{{Conv: "c", Seq: 1, Msg: &clientpb.Message{Seq: 1, Body: []byte("x")}}}
	entry := []*pb.NotifyEntry{{ConnId: k.c.id, Uid: "u1"}}
	k.setBuffered(1000)
	notify(t, kc, "gw-1", 0xE1, msgs, entry)
	waitFor(t, "inline frame", func() bool { return len(notifyFrames(t, k)) == 1 })
	k.setBuffered(1001)
	notify(t, kc, "gw-1", 0xE1, msgs, entry)
	waitFor(t, "plain frame", func() bool { return len(notifyFrames(t, k)) == 2 })
	fs := notifyFrames(t, k)
	if fs[0].Msg == nil || fs[1].Msg != nil {
		t.Fatalf("frames: %v, %v", fs[0], fs[1])
	}
	if notifies(l, "inline") != 1 || notifies(l, "stripped") != 1 {
		t.Fatalf("inline %v stripped %v", notifies(l, "inline"), notifies(l, "stripped"))
	}
	if k.isClosed() {
		t.Fatal("the link was closed")
	}
}

func TestNotifyManyEntriesOneConnKeepOrder(t *testing.T) {
	l := newLive(t, nil)
	kc := l.kickClient(t)
	k := l.loginLive(t, 0, "u1")
	var msgs []*pb.NotifyMsg
	var entries []*pb.NotifyEntry
	for i := range 50 {
		msgs = append(msgs, &pb.NotifyMsg{Conv: "c", Seq: int64(i + 1)})
		entries = append(entries, &pb.NotifyEntry{ConnId: k.c.id, Uid: "u1", Msg: uint32(i)})
	}
	notify(t, kc, "gw-1", 0xE1, msgs, entries)
	waitFor(t, "50 frames", func() bool { return len(notifyFrames(t, k)) == 50 })
	for i, n := range notifyFrames(t, k) {
		if n.Seq != int64(i+1) {
			t.Fatalf("frame %d has seq %d", i, n.Seq)
		}
	}
}
