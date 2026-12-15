package msg

import (
	"context"

	"github.com/Tallinzp/goim/api/clientpb"
	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/msgstore"
)

// Sync returns the caller's index entries changed after the request's ver
// (spec: Sync, pull and read position). Like Pull, it has no ownership check.
func (s *Service) Sync(ctx context.Context, r *pb.SyncRequest) (*clientpb.SyncResp, error) {
	c := r.GetCaller()
	if _, err := checkCaller(c, false); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.SyncTimeout)
	defer cancel()
	res, err := s.msgs.Sync(ctx, msgstore.SyncReq{AppID: c.GetAppid(), UID: c.GetUid(), Ver: r.GetReq().GetVer()})
	resp := &clientpb.SyncResp{Code: code(err)}
	s.m.Syncs.WithLabelValues(codeLabel(resp.Code)).Inc()
	if err != nil {
		return resp, nil
	}
	resp.More, resp.Ver = res.More, res.Ver
	resp.Entries = make([]*clientpb.ConvEntry, len(res.Entries))
	for i, e := range res.Entries {
		resp.Entries[i] = &clientpb.ConvEntry{Conv: e.Conv, Last: e.Last, Read: e.Read, Join: e.Join, Left: e.Left, V: e.V}
	}
	s.m.SyncEntries.Observe(float64(len(res.Entries)))
	return resp, nil
}

// Read raises the caller's read position (spec: Sync, pull and read
// position). It needs membership, not ownership.
func (s *Service) Read(ctx context.Context, r *pb.ReadRequest) (*clientpb.ReadAck, error) {
	c := r.GetCaller()
	if _, err := checkCaller(c, false); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.ReadTimeout)
	defer cancel()
	q := r.GetReq()
	err := s.msgs.MarkRead(ctx, msgstore.ReadReq{AppID: c.GetAppid(), UID: c.GetUid(), Conv: q.GetConv(), Seq: q.GetSeq()})
	if err == nil {
		s.m.UconvWrites.WithLabelValues("read").Inc()
	}
	ack := &clientpb.ReadAck{Code: code(err)}
	s.m.Reads.WithLabelValues(codeLabel(ack.Code)).Inc()
	return ack, nil
}
