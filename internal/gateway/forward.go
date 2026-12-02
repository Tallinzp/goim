package gateway

import (
	"math/rand/v2"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/session"
	"google.golang.org/protobuf/proto"
)

// forward handles a SEND or PULL frame of an ONLINE connection, on its loop
// (messaging spec: Architecture, In-flight limit). The call to msg runs on
// its own goroutine; forwardDone writes the reply back on the loop.
func (g *Gateway) forward(c *Conn, cmd clientpb.Cmd, reqID uint32, body []byte) {
	pull := cmd == clientpb.Cmd_CMD_PULL
	switch {
	case c.msgInflight >= g.cfg.MsgInflight:
		g.msgBusy(c, reqID, "inflight")
		return
	case pull && c.msgPulls >= g.cfg.MsgInflightPull:
		g.msgBusy(c, reqID, "pull")
		return
	}
	label, respCmd := "send", clientpb.Cmd_CMD_SEND_ACK
	var req, fail proto.Message = &clientpb.SendReq{}, &clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_UNAVAILABLE}
	if pull {
		label, respCmd = "pull", clientpb.Cmd_CMD_PULL_RESP
		req, fail = &clientpb.PullReq{}, &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_UNAVAILABLE}
	}
	if err := proto.Unmarshal(body, req); err != nil {
		g.m.MsgRequests.WithLabelValues(label, "bad_request").Inc()
		bad := proto.Message(&clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_BAD_REQUEST})
		if pull {
			bad = &clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_BAD_REQUEST}
		}
		g.send(c, respCmd, reqID, bad)
		return
	}
	c.msgInflight++
	if pull {
		c.msgPulls++
	}
	ls, id, caller := c.ls, c.id, g.caller(c)
	go func() {
		ctx, cancel := g.rpcCtx(g.runCtx, g.cfg.MsgTimeout)
		defer cancel()
		var reply proto.Message
		var err error
		if pull {
			reply, err = g.msgC.Pull(ctx, &pb.PullRequest{Caller: caller, Req: req.(*clientpb.PullReq)})
		} else {
			reply, err = g.msgC.Send(ctx, &pb.SendRequest{Caller: caller, Req: req.(*clientpb.SendReq)})
		}
		result := "ok"
		if err != nil {
			reply, result = fail, "unavailable"
		}
		_ = ls.loop().Execute(func() { g.forwardDone(ls, id, pull, respCmd, reqID, reply, result) })
	}()
}

// forwardDone runs on the loop when msg answered or the call failed. A reply
// for a connection that closed meanwhile is dropped.
func (g *Gateway) forwardDone(ls *loopState, id uint64, pull bool, cmd clientpb.Cmd, reqID uint32, reply proto.Message, result string) {
	label := "send"
	if pull {
		label = "pull"
	}
	c := ls.conns[id]
	if c == nil {
		g.m.MsgRequests.WithLabelValues(label, "dropped").Inc()
		return
	}
	c.msgInflight--
	if pull {
		c.msgPulls--
	}
	if c.closing || c.state != stateOnline {
		g.m.MsgRequests.WithLabelValues(label, "dropped").Inc()
		return
	}
	g.m.MsgRequests.WithLabelValues(label, result).Inc()
	g.send(c, cmd, reqID, reply)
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
