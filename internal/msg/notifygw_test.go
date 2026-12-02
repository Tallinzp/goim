package msg

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	pb "github.com/Tallinzp/goim/api/internalpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// fakeGateway records every NotifyRequest. A non-nil block holds each Notify
// (after recording it) until block is closed or the call is cancelled.
type fakeGateway struct {
	pb.UnimplementedGatewayServer
	mu    sync.Mutex
	reqs  []*pb.NotifyRequest
	block chan struct{}
	// onNotify, if set, runs for each request after it is recorded.
	onNotify func(*pb.NotifyRequest)
}

func (g *fakeGateway) Notify(ctx context.Context, r *pb.NotifyRequest) (*pb.NotifyReply, error) {
	g.mu.Lock()
	g.reqs = append(g.reqs, r)
	fn := g.onNotify
	g.mu.Unlock()
	if fn != nil {
		fn(r)
	}
	if g.block != nil {
		select {
		case <-g.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &pb.NotifyReply{}, nil
}

func (g *fakeGateway) requests() []*pb.NotifyRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*pb.NotifyRequest(nil), g.reqs...)
}

func (g *fakeGateway) entryCount() int {
	n := 0
	for _, r := range g.requests() {
		n += len(r.Entries)
	}
	return n
}

// startGateway serves g on a local port and returns its address.
func startGateway(t *testing.T, g *fakeGateway) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterGatewayServer(srv, g)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// blackhole accepts TCP connections and never answers.
func blackhole(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		lis.Close()
		mu.Lock()
		for _, c := range held {
			c.Close()
		}
		mu.Unlock()
	})
	return lis.Addr().String()
}

// staticDial maps gateway names to addresses and counts the dials.
func staticDial(addrs map[string]string) (DialFunc, *atomic.Int64) {
	var dials atomic.Int64
	return func(gw string) (*grpc.ClientConn, error) {
		dials.Add(1)
		return grpc.NewClient("passthrough:///"+addrs[gw], grpc.WithTransportCredentials(insecure.NewCredentials()))
	}, &dials
}
