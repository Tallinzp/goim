package gateway

import (
	"context"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
)

// kickServer is the whole Gateway service, called by pod DNS: Kick from Logic
// (spec: Kick handling) and Notify from msg (notify.go). It never blocks on a
// loop: each is applied by an Execute on the connection's loop, found from
// conn_id >> 48.
type kickServer struct {
	pb.UnimplementedGatewayServer
	g *Gateway
}

func (k kickServer) Kick(ctx context.Context, req *pb.KickRequest) (*pb.KickReply, error) {
	after, err := k.g.kickFault(ctx, req.GetConnId())
	if err != nil {
		return nil, err
	}
	reply := k.kick(req)
	if after != nil { // the Kick was carried out; its reply is late or lost
		if err := faultErr(ctx, *after, "Kick reply lost"); err != nil {
			return nil, err
		}
	}
	return reply, nil
}

func (k kickServer) kick(req *pb.KickRequest) *pb.KickReply {
	g := k.g
	// A Kick for another epoch of this pod name is ignored (race 4).
	if req.GetGw().GetGateway() != g.cfg.GatewayID || req.GetGw().GetEpoch() != g.cfg.Epoch {
		g.m.Kicks.WithLabelValues("ignored").Inc()
		return &pb.KickReply{}
	}
	ls := g.loops.byWorker(req.GetConnId() >> 48)
	if ls == nil {
		g.m.Kicks.WithLabelValues("ignored").Inc()
		return &pb.KickReply{}
	}
	id, reason := req.GetConnId(), clientpb.KickReason(req.GetReason())
	if ls.loop().Execute(func() { g.kickOnLoop(ls, id, reason) }) != nil {
		g.m.Kicks.WithLabelValues("ignored").Inc()
	}
	return &pb.KickReply{}
}

// kickOnLoop: ONLINE → Kick frame and close; AUTH_PENDING with a Login in
// flight → kick-pending, applied when the Login reply arrives; anything else
// (HANDSHAKE, CLOSED, unknown conn_id) is ignored.
func (g *Gateway) kickOnLoop(ls *loopState, id uint64, reason clientpb.KickReason) {
	c := ls.conns[id]
	switch {
	case reason == clientpb.KickReason_KICK_REASON_UNSPECIFIED || c == nil || c.closing:
		g.m.Kicks.WithLabelValues("ignored").Inc()
	case c.state == stateOnline:
		g.kickConn(c, reason, "kick")
		g.m.Kicks.WithLabelValues("closed").Inc()
	case c.state == stateAuthPending && c.outcome == loginPending:
		c.kickPending = reason
		g.m.Kicks.WithLabelValues("pending").Inc()
	default:
		g.m.Kicks.WithLabelValues("ignored").Inc()
	}
}
