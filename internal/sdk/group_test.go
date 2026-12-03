package sdk

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/Tallinzp/goim/api/clientpb"
	"google.golang.org/protobuf/proto"
)

const convG = "g:app:0123456789abcdef01234567"

func groupOK(seq, ts int64) *clientpb.GroupResp {
	return &clientpb.GroupResp{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: convG, Seq: seq, Ts: ts}
}

// groupCalls returns the group commands the fake read and their bodies.
func (g *convGW) groupCalls() ([]clientpb.Cmd, []proto.Message) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.groups), slices.Clone(g.groupReqs)
}

func TestGroupCreateMovesHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.groupAcks = []*clientpb.GroupResp{groupOK(1, 10)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		res, err := c.GroupCreate(t.Context(), []string{"u2", "u3"})
		if want := (GroupResult{Conv: convG, Seq: 1, Ts: 10}); err != nil || res != want {
			t.Fatalf("GroupCreate = %+v, %v; want %+v", res, err, want)
		}
		cmds, reqs := g.groupCalls()
		if len(cmds) != 1 || cmds[0] != clientpb.Cmd_CMD_GROUP_CREATE {
			t.Fatalf("group commands %v, want one GROUP_CREATE", cmds)
		}
		req := reqs[0].(*clientpb.GroupCreate)
		if b, err := hex.DecodeString(req.Cmid); err != nil || len(b) != 16 || fmt.Sprint(req.Uids) != "[u2 u3]" {
			t.Fatalf("request %v, want uids [u2 u3] and a 32-hex cmid", req)
		}
		if evs := r.take(); len(evs) != 0 {
			t.Fatalf("events %v, want none", kinds(evs))
		}
		if cv := convEntry(t, c, convG); cv.Last != 1 || cv.Held != 1 {
			t.Fatalf("conv %+v, want Last 1, Held 1", cv)
		}
		g.push(inline(convG, 2))
		wantDelivered(t, r.take(), convG, "[2/i]")
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
	})
}

func TestGroupCallRetriesWithTheSameRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.groupAcks = []*clientpb.GroupResp{{Code: clientpb.MsgCode_MSG_CODE_UNAVAILABLE}, groupOK(1, 10)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		res, err := c.GroupCreate(t.Context(), []string{"u2"})
		if err != nil || res.Seq != 1 {
			t.Fatalf("GroupCreate = %+v, %v; want seq 1", res, err)
		}
		_, reqs := g.groupCalls()
		if len(reqs) != 2 || !proto.Equal(reqs[0], reqs[1]) {
			t.Fatalf("requests %v, want two equal GROUP_CREATEs", reqs)
		}
	})
}

func TestGroupNoChangeMovesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.groupAcks = []*clientpb.GroupResp{groupOK(0, 0)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		if _, err := c.GroupAdd(t.Context(), convG, []string{"u2"}); err != nil {
			t.Fatal(err)
		}
		r.take()
		if cs := c.Conversations(); len(cs) != 0 {
			t.Fatalf("index %v, want empty", cs)
		}
		if p := g.pullReqs(); len(p) != 0 {
			t.Fatalf("pulls %v, want none", p)
		}
	})
}

func TestGroupRemoveNotOwnerIsFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.groupAcks = []*clientpb.GroupResp{{Code: clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER}}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		_, err := c.GroupRemove(t.Context(), convG, "u3")
		var me *MsgError
		if !errors.As(err, &me) || me.Code != clientpb.MsgCode_MSG_CODE_NOT_GROUP_OWNER {
			t.Fatalf("GroupRemove error %v, want NOT_GROUP_OWNER", err)
		}
		if cmds, reqs := g.groupCalls(); len(cmds) != 1 || cmds[0] != clientpb.Cmd_CMD_GROUP_REMOVE ||
			reqs[0].(*clientpb.GroupRemove).Uid != "u3" {
			t.Fatalf("group commands %v %v, want one GROUP_REMOVE of u3", cmds, reqs)
		}
	})
}

func TestGroupLeaveAboveHeldPulls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.add(convG, 1, 2, 3, 4)
		g.groupAcks = []*clientpb.GroupResp{groupOK(4, 40)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		g.push(inline(convG, 1))
		g.push(inline(convG, 2))
		r.take()
		if _, err := c.GroupLeave(t.Context(), convG); err != nil {
			t.Fatal(err)
		}
		wantDelivered(t, r.take(), convG, "[3/p 4/p]")
		if got := pullAfters(g); got != "[g/2]" {
			t.Fatalf("pulls %s, want [g/2]", got)
		}
	})
}

// It documents review O4 (deferred, not fixed): an add resent after a lost
// answer finds the group as asked and answers seq 0, although the first try
// wrote the system message.
func TestGroupAddResentAnswersSeqZeroKnownLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newConvGW()
		g.groupAcks = []*clientpb.GroupResp{nil, groupOK(0, 0)}
		c, r := testClient(t, newFake(t, g.serve), &MemStore{}, nil)
		c.Connect()
		r.take()
		res, err := c.GroupAdd(t.Context(), convG, []string{"u2"})
		if want := (GroupResult{Conv: convG}); err != nil || res != want {
			t.Fatalf("GroupAdd = %+v, %v; want %+v", res, err, want)
		}
		if cmds, _ := g.groupCalls(); len(cmds) != 2 {
			t.Fatalf("group commands %v, want two GROUP_ADDs", cmds)
		}
	})
}
