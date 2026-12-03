package msg

import (
	"context"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/session"
	"google.golang.org/protobuf/proto"
)

// Group checks the caller's slot ownership, then applies the change
// (spec: Groups). A change with a message is fanned out and notified like
// a send; the calling connection is not notified.
func (s *Service) Group(ctx context.Context, r *pb.GroupRequest) (*clientpb.GroupResp, error) {
	c := r.GetCaller()
	p, err := checkCaller(c, true)
	if err != nil {
		return nil, err
	}
	q, op := groupReq(c, r)
	resp := s.group(ctx, c, p, q, op)
	s.m.Groups.WithLabelValues(op, codeLabel(resp.Code)).Inc()
	return resp, nil
}

// groupReq maps r's op to a store request and its metric label; no op set
// is "unknown".
func groupReq(c *pb.Caller, r *pb.GroupRequest) (msgstore.GroupReq, string) {
	q := msgstore.GroupReq{AppID: c.GetAppid(), Actor: c.GetUid(), ActorDev: c.GetDeviceId()}
	switch o := r.GetOp().(type) {
	case *pb.GroupRequest_Create:
		q.Op, q.UIDs, q.Cmid = clientpb.GroupOp_GROUP_OP_CREATE, o.Create.GetUids(), o.Create.GetCmid()
		return q, "create"
	case *pb.GroupRequest_Add:
		q.Op, q.Conv, q.UIDs = clientpb.GroupOp_GROUP_OP_ADD, o.Add.GetConv(), o.Add.GetUids()
		return q, "add"
	case *pb.GroupRequest_Leave:
		q.Op, q.Conv = clientpb.GroupOp_GROUP_OP_LEAVE, o.Leave.GetConv()
		return q, "leave"
	case *pb.GroupRequest_Remove:
		q.Op, q.Conv, q.UIDs = clientpb.GroupOp_GROUP_OP_REMOVE, o.Remove.GetConv(), []string{o.Remove.GetUid()}
		return q, "remove"
	}
	return q, "unknown"
}

func (s *Service) group(ctx context.Context, c *pb.Caller, p session.Platform, q msgstore.GroupReq, op string) *clientpb.GroupResp {
	if op == "unknown" {
		return &clientpb.GroupResp{Code: clientpb.MsgCode_MSG_CODE_BAD_REQUEST}
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.SendTimeout)
	defer cancel()
	if oc := s.checkOwner(ctx, c, p); oc != clientpb.MsgCode_MSG_CODE_OK {
		return &clientpb.GroupResp{Code: oc}
	}
	res, err := s.msgs.Group(ctx, q)
	if err != nil {
		return &clientpb.GroupResp{Code: code(err)}
	}
	switch {
	case res.Seq == 0: // nothing changed: no message
	case !res.Dup:
		s.members.put(memberKey{res.Conv, res.MVer}, res.Members)
		n := notice{exclude: c.GetOwner(), ts: res.TS}
		if body, err := proto.Marshal(res.Change); err == nil {
			n.msg = &clientpb.Message{From: c.GetUid(), FromDev: c.GetDeviceId(), Kind: clientpb.MsgKind_MSG_KIND_SYSTEM,
				Ts: res.TS, Body: body}
		}
		s.startFanOut(c.GetAppid(), res.Conv, res.Seq, res.MVer, res.Change, n)
	case !res.Fanned:
		// A CREATE resent before its fan-out finished: redo it like a send's
		// dedup hit (plain notify, members read from the head).
		s.startFanOut(c.GetAppid(), res.Conv, res.Seq, 0, res.Change, notice{exclude: c.GetOwner()})
	}
	return &clientpb.GroupResp{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: res.Conv, Seq: res.Seq, Ts: res.TS}
}
