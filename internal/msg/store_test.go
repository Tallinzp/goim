package msg

import (
	"strings"
	"testing"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testmongo"
	"github.com/Tallinzp/goim/internal/testredis"
	"google.golang.org/protobuf/proto"
)

func realRig(t *testing.T) *rig {
	t.Helper()
	return realRigWith(t, DefaultConfig())
}

func realRigWith(t *testing.T, cfg Config) *rig {
	t.Helper()
	return realRigDial(t, cfg, nil)
}

func realRigDial(t *testing.T, cfg Config, dial DialFunc) *rig {
	t.Helper()
	db := testmongo.DB(t)
	ms := msgstore.New(db, msgstore.DefaultConfig())
	if err := ms.EnsureIndexes(bg); err != nil {
		t.Fatal(err)
	}
	return newRigWith(t, cfg, ms, dial)
}

func TestSendAndPullThroughTheService(t *testing.T) {
	r := realRig(t)
	a, b, c := caller(testredis.UID()), caller(testredis.UID()), caller(testredis.UID())
	own(t, r.rdb, a)
	req := &clientpb.SendReq{ToUid: b.Uid, Cmid: "c1", Body: []byte("hello")}
	ack := r.send(t, a, req)
	conv, _ := msgstore.SingleConv("app", a.Uid, b.Uid)
	if ack.Code != cOK || ack.Seq != 1 || ack.Conv != conv || ack.Ts == 0 {
		t.Fatalf("send: %v", ack)
	}
	if again := r.send(t, a, req); again.Code != cOK || again.Seq != 1 || again.Ts != ack.Ts {
		t.Fatalf("resend: %v", again)
	}
	resp := r.pull(t, b, &clientpb.PullReq{Conv: conv})
	want := &clientpb.Message{Seq: 1, From: a.Uid, FromDev: a.DeviceId, Cmid: "c1", Kind: clientpb.MsgKind_MSG_KIND_USER, Ts: ack.Ts, Body: []byte("hello")}
	if resp.Code != cOK || len(resp.Msgs) != 1 || !proto.Equal(resp.Msgs[0], want) || resp.More {
		t.Fatalf("pull: %v", resp)
	}
	if got := r.pull(t, c, &clientpb.PullReq{Conv: conv}); got.Code != clientpb.MsgCode_MSG_CODE_NOT_MEMBER {
		t.Fatalf("non-member pull: %v", got)
	}
	r.rdb.Del(bg, "sess:{"+a.Uid+"}")
	r.clk.move(31e9) // past the cache entry
	if got := r.send(t, a, &clientpb.SendReq{ToUid: b.Uid, Cmid: "c2"}); got.Code != cMissing {
		t.Fatalf("no field: %v", got)
	}
	if got := r.pull(t, b, &clientpb.PullReq{Conv: conv}); len(got.Msgs) != 1 {
		t.Fatalf("OWNER_MISSING stored a message: %v", got)
	}
}

// Review Focus 5: a full page encodes below 32,768 bytes.
func TestFullPullPageFitsTheResponseLimit(t *testing.T) {
	r := realRig(t)
	long := func(c byte) string { return strings.Repeat(string(c), 64) }
	a, b := caller(long('a')), caller(long('b'))
	a.DeviceId = long('d')
	own(t, r.rdb, a)
	for i := range 6 {
		req := &clientpb.SendReq{ToUid: b.Uid, Cmid: long(byte('0' + i)), Body: make([]byte, 6144)}
		if ack := r.send(t, a, req); ack.Code != cOK {
			t.Fatalf("send %d: %v", i, ack)
		}
	}
	conv, _ := msgstore.SingleConv("app", a.Uid, b.Uid)
	resp := r.pull(t, b, &clientpb.PullReq{Conv: conv})
	if n := proto.Size(resp); n > 32768 || !resp.More || len(resp.Msgs) == 0 {
		t.Fatalf("page: %d bytes, %d msgs, more %v", n, len(resp.Msgs), resp.More)
	}
}
