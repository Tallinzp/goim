package gateway

import (
	"context"
	"math/rand/v2"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/session"
	"google.golang.org/protobuf/proto"
)

// msgCmd describes one client command forwarded to msg.
type msgCmd struct {
	label string // MsgRequests label: send | pull | sync | read | group
	resp  clientpb.Cmd
	heavy bool // counts in MsgInflightPull: PULL and SYNC
	req   func() proto.Message
	reply func(clientpb.MsgCode) proto.Message // the BAD_REQUEST / UNAVAILABLE reply
	call  func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error)
}

// msgCmds drives forward and forwardDone.
var msgCmds = map[clientpb.Cmd]msgCmd{
	clientpb.Cmd_CMD_SEND: {label: "send", resp: clientpb.Cmd_CMD_SEND_ACK,
		req:   func() proto.Message { return &clientpb.SendReq{} },
		reply: func(code clientpb.MsgCode) proto.Message { return &clientpb.SendAck{Code: code} },
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Send(ctx, &pb.SendRequest{Caller: caller, Req: req.(*clientpb.SendReq)})
		}},
	clientpb.Cmd_CMD_PULL: {label: "pull", resp: clientpb.Cmd_CMD_PULL_RESP, heavy: true,
		req:   func() proto.Message { return &clientpb.PullReq{} },
		reply: func(code clientpb.MsgCode) proto.Message { return &clientpb.PullResp{Code: code} },
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Pull(ctx, &pb.PullRequest{Caller: caller, Req: req.(*clientpb.PullReq)})
		}},
	clientpb.Cmd_CMD_SYNC: {label: "sync", resp: clientpb.Cmd_CMD_SYNC_RESP, heavy: true,
		req:   func() proto.Message { return &clientpb.SyncReq{} },
		reply: func(code clientpb.MsgCode) proto.Message { return &clientpb.SyncResp{Code: code} },
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Sync(ctx, &pb.SyncRequest{Caller: caller, Req: req.(*clientpb.SyncReq)})
		}},
	clientpb.Cmd_CMD_READ: {label: "read", resp: clientpb.Cmd_CMD_READ_ACK,
		req:   func() proto.Message { return &clientpb.ReadReq{} },
		reply: func(code clientpb.MsgCode) proto.Message { return &clientpb.ReadAck{Code: code} },
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Read(ctx, &pb.ReadRequest{Caller: caller, Req: req.(*clientpb.ReadReq)})
		}},
	clientpb.Cmd_CMD_GROUP_CREATE: {label: "group", resp: clientpb.Cmd_CMD_GROUP_RESP,
		req:   func() proto.Message { return &clientpb.GroupCreate{} },
		reply: groupReply,
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Group(ctx, &pb.GroupRequest{Caller: caller, Op: &pb.GroupRequest_Create{Create: req.(*clientpb.GroupCreate)}})
		}},
	clientpb.Cmd_CMD_GROUP_ADD: {label: "group", resp: clientpb.Cmd_CMD_GROUP_RESP,
		req:   func() proto.Message { return &clientpb.GroupAdd{} },
		reply: groupReply,
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Group(ctx, &pb.GroupRequest{Caller: caller, Op: &pb.GroupRequest_Add{Add: req.(*clientpb.GroupAdd)}})
		}},
	clientpb.Cmd_CMD_GROUP_LEAVE: {label: "group", resp: clientpb.Cmd_CMD_GROUP_RESP,
		req:   func() proto.Message { return &clientpb.GroupLeave{} },
		reply: groupReply,
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Group(ctx, &pb.GroupRequest{Caller: caller, Op: &pb.GroupRequest_Leave{Leave: req.(*clientpb.GroupLeave)}})
		}},
	clientpb.Cmd_CMD_GROUP_REMOVE: {label: "group", resp: clientpb.Cmd_CMD_GROUP_RESP,
		req:   func() proto.Message { return &clientpb.GroupRemove{} },
		reply: groupReply,
		call: func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error) {
			return c.Group(ctx, &pb.GroupRequest{Caller: caller, Op: &pb.GroupRequest_Remove{Remove: req.(*clientpb.GroupRemove)}})
		}},
}

func groupReply(code clientpb.MsgCode) proto.Message { return &clientpb.GroupResp{Code: code} }

// forward handles a SEND, PULL, SYNC, READ or GROUP_* frame of an ONLINE connection,
// on its loop (messaging spec: Architecture, In-flight limit). The call to
// msg runs on its own goroutine; forwardDone writes the reply back on the
// loop. PULL and SYNC share the heavy limit (its Busy label stays "pull").
func (g *Gateway) forward(c *Conn, cmd clientpb.Cmd, reqID uint32, body []byte) {
	mc := msgCmds[cmd]
	switch {
	case c.msgInflight >= g.cfg.MsgInflight:
		g.msgBusy(c, reqID, "inflight")
		return
	case mc.heavy && c.msgHeavy >= g.cfg.MsgInflightPull:
		g.msgBusy(c, reqID, "pull")
		return
	}
	req := mc.req()
	if err := proto.Unmarshal(body, req); err != nil {
		g.m.MsgRequests.WithLabelValues(mc.label, "bad_request").Inc()
		g.send(c, mc.resp, reqID, mc.reply(clientpb.MsgCode_MSG_CODE_BAD_REQUEST))
		return
	}
	c.msgInflight++
	if mc.heavy {
		c.msgHeavy++
	}
	ls, id, caller := c.ls, c.id, g.caller(c)
	go func() {
		ctx, cancel := g.rpcCtx(g.runCtx, g.cfg.MsgTimeout)
		defer cancel()
		reply, err := mc.call(ctx, g.msgC, caller, req)
		result := "ok"
		if err != nil {
			reply, result = mc.reply(clientpb.MsgCode_MSG_CODE_UNAVAILABLE), "unavailable"
		}
		_ = ls.loop().Execute(func() { g.forwardDone(ls, id, mc, reqID, reply, result) })
	}()
}

// forwardDone runs on the loop when msg answered or the call failed. A reply
// for a connection that closed meanwhile is dropped.
func (g *Gateway) forwardDone(ls *loopState, id uint64, mc msgCmd, reqID uint32, reply proto.Message, result string) {
	c := ls.conns[id]
	if c == nil {
		g.m.MsgRequests.WithLabelValues(mc.label, "dropped").Inc()
		return
	}
	c.msgInflight--
	if mc.heavy {
		c.msgHeavy--
	}
	if c.closing || c.state != stateOnline {
		g.m.MsgRequests.WithLabelValues(mc.label, "dropped").Inc()
		return
	}
	g.m.MsgRequests.WithLabelValues(mc.label, result).Inc()
	g.send(c, mc.resp, reqID, reply)
	if ack, ok := reply.(*clientpb.SendAck); ok && ack.GetCode() == clientpb.MsgCode_MSG_CODE_OWNER_MISSING {
		g.queueMissing(c)
	}
}

// caller is c's identity for msg: Logic's verified uid, the slot, and
// owner = gw|epoch|conn_id.
func (g *Gateway) caller(c *Conn) *pb.Caller {
	return &pb.Caller{Uid: c.uid, Appid: c.appid, Platform: c.platform, DeviceId: c.deviceID,
		Owner: session.Owner(g.cfg.GatewayID, g.cfg.Epoch, c.id)}
}

// msgBusy refuses one request: Busy{retry_after uniform in BusyRetry} with
// its req_id. Unlike busy, it does not close the connection.
func (g *Gateway) msgBusy(c *Conn, reqID uint32, limit string) {
	g.m.MsgBusy.WithLabelValues(limit).Inc()
	w := g.cfg.BusyRetry
	after := w.Lo + rand.N(w.Hi-w.Lo+1)
	g.send(c, clientpb.Cmd_CMD_BUSY, reqID, &clientpb.Busy{RetryAfterMs: uint32(after.Milliseconds())})
}
