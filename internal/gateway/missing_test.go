package gateway

import (
	"slices"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// newMissing is a live gateway whose msg answers every SEND OWNER_MISSING.
func newMissing(t *testing.T, mod func(*Config)) *live {
	t.Helper()
	l := newLive(t, mod)
	l.g.msgC = &fakeMsg{send: func(*pb.SendRequest) (*clientpb.SendAck, error) {
		return &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OWNER_MISSING}, nil
	}}
	return l
}

func missing(l *live, result string) float64 {
	return testutil.ToFloat64(l.g.m.MissingReconciles.WithLabelValues(result))
}

func chunkCount(l *live) int { return get(l.logic, func() int { return len(l.logic.chunks) }) }

func (l *live) sendMsg(k *fakeLink, reqID uint32) {
	l.frame(k, clientpb.Cmd_CMD_SEND, reqID, sendBody)
}

func notInChunk(k *fakeLink) bool {
	return onLoop(k, func(c *Conn) bool { return !c.inChunk && !c.missingQueued })
}

func TestOwnerMissingSendsAOneEntryChunk(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	l.sendMsg(k, 5)
	f := frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)[0]
	if ack := decode(t, f, &clientpb.SendAck{}); f.reqID != 5 || ack.Code != clientpb.MsgCode_MSG_CODE_OWNER_MISSING {
		t.Fatalf("SEND_ACK req_id %d code %v, want 5 OWNER_MISSING", f.reqID, ack.Code)
	}
	waitFor(t, "one chunk", func() bool { return chunkCount(l) == 1 })
	c := get(l.logic, func() *pb.ReconcileChunk { return l.logic.chunks[0] })
	if ids := chunkIDs(c); !slices.Equal(ids, []uint64{k.c.id}) {
		t.Fatalf("chunk holds %x, want only %x", ids, k.c.id)
	}
	if e := c.GetEntries()[0]; e.GetUid() != "u1" || e.GetDeviceId() != "dev-u1" || e.GetConnSeq() != 1 ||
		e.GetLoginMs() == 0 || e.GetTokIatMs() != 1 {
		t.Fatalf("entry %v lacks the session fields", e)
	}
	if n := missing(l, "sent"); n != 1 {
		t.Fatalf("sent %v, want 1", n)
	}
	waitFor(t, "the chunk resolved", func() bool { return notInChunk(k) })
	time.Sleep(300 * time.Millisecond)
	if n := passes(l); n != 0 {
		t.Fatalf("%d ReconcileEnds, want 0", n)
	}
}

func TestOwnerMissingCoalescesPerConnection(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	sent, release := l.blockChunks(false)
	for i := range 5 {
		l.sendMsg(k, uint32(10+i))
	}
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 5)
	<-sent
	waitFor(t, "4 coalesced", func() bool { return missing(l, "coalesced") == 4 })
	if n := chunkCount(l); n != 1 {
		t.Fatalf("%d chunks, want 1", n)
	}
	release()
	waitFor(t, "the chunk resolved", func() bool { return notInChunk(k) })
	l.sendMsg(k, 20)
	waitFor(t, "a second chunk", func() bool { return chunkCount(l) == 2 && missing(l, "sent") == 2 })
}

func TestOwnerMissingQueueIsBounded(t *testing.T) {
	l := newMissing(t, func(c *Config) { c.Reconcile.MissingQueue, c.Reconcile.MissingInFlight = 1, 1 })
	k1, k2, k3 := l.loginLive(t, 0, "u1"), l.loginLive(t, 1, "u2"), l.loginLive(t, 2, "u3")
	sent, release := l.blockChunks(false)
	l.sendMsg(k1, 5)
	<-sent
	l.sendMsg(k2, 5)
	frames(t, k2, clientpb.Cmd_CMD_SEND_ACK, 1)
	l.sendMsg(k3, 5)
	frames(t, k3, clientpb.Cmd_CMD_SEND_ACK, 1)
	waitFor(t, "one dropped", func() bool { return missing(l, "dropped") == 1 })
	if n := chunkCount(l); n != 1 {
		t.Fatalf("%d chunks while the only slot is taken, want 1", n)
	}
	release()
	waitFor(t, "the queued one sent", func() bool { return chunkCount(l) == 2 && missing(l, "sent") == 2 })
	if ids := chunkIDs(get(l.logic, func() *pb.ReconcileChunk { return l.logic.chunks[1] })); !slices.Equal(ids, []uint64{k2.c.id}) {
		t.Fatalf("second chunk holds %x, want the queued %x", ids, k2.c.id)
	}
}

func TestOneEntryChunkHoldsTheLogout(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	sent, release := l.blockChunks(false)
	l.sendMsg(k, 5)
	<-sent
	l.frame(k, clientpb.Cmd_CMD_LOGOUT, 6, nil)
	time.Sleep(300 * time.Millisecond)
	if n := logoutCalls(l, k.c.id); n != 0 {
		t.Fatal("Logout sent while the one-entry chunk was unresolved")
	}
	release()
	waitFor(t, "Logout after the reply", func() bool { return logoutCalls(l, k.c.id) == 1 })
}

func TestOneEntryNotOwnerIsKicked(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	l.logic.set(func() {
		l.logic.reconcile = func(c *pb.ReconcileChunk) (*pb.ReconcileReply, error) {
			return &pb.ReconcileReply{Results: []*pb.ReconcileResult{{Code: pb.ReconcileCode_RECONCILE_CODE_NOT_OWNER,
				Reason: pb.KickReason_KICK_REASON_REPLACED}}}, nil
		}
	})
	l.sendMsg(k, 5)
	waitFor(t, "the close", k.isClosed)
	var m clientpb.Kick
	if !k.last(t, clientpb.Cmd_CMD_KICK, &m) || m.Reason != clientpb.KickReason_KICK_REASON_REPLACED {
		t.Fatalf("want a REPLACED Kick, got %v", &m)
	}
}

func TestOneEntryChunkIsNotAPassChunk(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	l.sendMsg(k, 5)
	waitFor(t, "the chunk resolved", func() bool { return chunkCount(l) == 1 && notInChunk(k) })
	if n := len(l.g.recon.resolved); n != 0 {
		t.Fatalf("%d resolutions reported to the pass controller, want 0", n)
	}
	end := l.pass(t)
	if count(end.GetTrackedConnIds(), k.c.id) != 1 {
		t.Fatalf("ReconcileEnd tracks %x, want %x in it", end.GetTrackedConnIds(), k.c.id)
	}
}

func TestNoOneEntryChunkWhileDraining(t *testing.T) {
	l := newMissing(t, nil)
	k := l.loginLive(t, 0, "u1")
	l.g.draining.Store(true)
	l.sendMsg(k, 5)
	frames(t, k, clientpb.Cmd_CMD_SEND_ACK, 1)
	waitFor(t, "skipped", func() bool { return missing(l, "skipped") == 1 })
	time.Sleep(300 * time.Millisecond)
	if n := chunkCount(l); n != 0 {
		t.Fatalf("%d chunks while draining, want 0", n)
	}
}

func TestPullNeverTriggers(t *testing.T) {
	l := newMissing(t, nil)
	l.g.msgC = &fakeMsg{pull: func(*pb.PullRequest) (*clientpb.PullResp, error) {
		return &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_OWNER_MISSING}, nil
	}}
	k := l.loginLive(t, 0, "u1")
	l.frame(k, clientpb.Cmd_CMD_PULL, 5, &clientpb.PullReq{Conv: "s:app:a:b"})
	frames(t, k, clientpb.Cmd_CMD_PULL_RESP, 1)
	time.Sleep(300 * time.Millisecond)
	if n := chunkCount(l); n != 0 {
		t.Fatalf("%d chunks after a PULL, want 0", n)
	}
	for _, r := range []string{"sent", "coalesced", "dropped", "skipped"} {
		if n := missing(l, r); n != 0 {
			t.Fatalf("%s %v, want 0", r, n)
		}
	}
}
