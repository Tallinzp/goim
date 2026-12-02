package gateway

import (
	"context"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"google.golang.org/protobuf/proto"
)

// notifyItem is one entry for a loop: the connection and its message's
// encoded bodies. The slices are shared by every entry of one message;
// Link.Send does not keep them.
type notifyItem struct {
	connID uint64
	uid    string
	inline []byte // nil: the message has no inline form
	plain  []byte
	ts     int64
}

// Notify is msg's batched NOTIFY call (spec: Notify path). Each message is
// encoded once here, the entries are grouped by loop, and one Execute per
// loop applies them. It does not wait for the loops.
func (k kickServer) Notify(ctx context.Context, req *pb.NotifyRequest) (*pb.NotifyReply, error) {
	g := k.g
	n := len(req.GetEntries())
	if req.GetGw().GetGateway() != g.cfg.GatewayID || req.GetGw().GetEpoch() != g.cfg.Epoch {
		g.m.Notifies.WithLabelValues("ignored").Add(float64(n))
		return &pb.NotifyReply{}, nil
	}
	type bodies struct{ inline, plain []byte }
	enc := make([]*bodies, len(req.GetMsgs()))
	byWorker := make(map[uint64][]notifyItem)
	for _, e := range req.GetEntries() {
		i := int(e.GetMsg())
		if i >= len(enc) {
			g.m.Notifies.WithLabelValues("bad").Inc()
			continue
		}
		if enc[i] == nil {
			m := req.GetMsgs()[i]
			b := &bodies{}
			var err error
			if b.plain, err = proto.Marshal(&clientpb.Notify{Conv: m.GetConv(), Seq: m.GetSeq()}); err == nil && m.GetMsg() != nil {
				b.inline, err = proto.Marshal(&clientpb.Notify{Conv: m.GetConv(), Seq: m.GetSeq(), Msg: m.GetMsg()})
			}
			if err != nil {
				g.log.Error("marshal notify", "err", err)
				g.m.Notifies.WithLabelValues("bad").Inc()
				continue
			}
			enc[i] = b
		}
		w := e.GetConnId() >> 48
		byWorker[w] = append(byWorker[w], notifyItem{connID: e.GetConnId(), uid: e.GetUid(),
			inline: enc[i].inline, plain: enc[i].plain, ts: req.GetMsgs()[i].GetTs()})
	}
	for w, items := range byWorker {
		ls := g.loops.byWorker(w)
		if ls == nil || ls.loop().Execute(func() { g.notifyOnLoop(ls, items) }) != nil {
			g.m.Notifies.WithLabelValues("unknown").Add(float64(len(items)))
		}
	}
	return &pb.NotifyReply{}, nil
}

// notifyOnLoop sends each entry's NOTIFY to its connection, if that is still
// ONLINE as the same user. Above half the transport's cap of queued bytes an
// inline notify goes out plain; the client then pulls the message.
func (g *Gateway) notifyOnLoop(ls *loopState, items []notifyItem) {
	for _, it := range items {
		c := ls.conns[it.connID]
		if c == nil || c.closing || c.state != stateOnline || c.uid != it.uid {
			g.m.Notifies.WithLabelValues("unknown").Inc()
			continue
		}
		body, result := it.plain, "plain"
		if it.inline != nil {
			if c.link.Buffered() <= g.NotifyStripAbove() {
				body, result = it.inline, "inline"
			} else {
				result = "stripped"
			}
		}
		c.link.Send(clientpb.Cmd_CMD_NOTIFY, 0, body)
		g.m.Notifies.WithLabelValues(result).Inc()
		if it.ts > 0 {
			g.m.NotifyDelay.Observe(max(float64(g.now().UnixMilli()-it.ts), 0) / 1000)
		}
	}
}
