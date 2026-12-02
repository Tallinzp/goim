package msg

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/pprofhttp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// ServerConfig is what a msg pod listens on.
type ServerConfig struct {
	GRPCAddr  string // Msg service (":9200")
	AdminAddr string // /metrics, /healthz, /readyz, /debug/pprof/ (":9090")
}

// DefaultServerConfig returns the ports the gateways and probes expect.
func DefaultServerConfig() ServerConfig { return ServerConfig{GRPCAddr: ":9200", AdminAddr: ":9090"} }

// Server is a msg pod's process side: the gRPC server, the admin server and
// the ownership cache sweeper.
type Server struct {
	svc     *Service
	sc      ServerConfig
	grpc    *grpc.Server
	admin   *http.Server
	lis     [2]net.Listener
	serving atomic.Bool
	wg      sync.WaitGroup
}

// NewServer wires a msg pod. Call Start, then Stop.
func NewServer(svc *Service, sc ServerConfig, reg *prometheus.Registry) *Server {
	s := &Server{svc: svc, sc: sc}
	s.grpc = grpc.NewServer(
		grpc.ChainUnaryInterceptor(s.observe),
		// The gateway pings every 20s, as it does Logic.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}))
	pb.RegisterMsgServer(s.grpc, svc)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	pprofhttp.Register(mux)
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.serving.Load() {
			http.Error(w, "not ready: not serving", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	s.admin = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return s
}

// Start binds both listeners, serves, and sweeps the ownership cache until
// ctx ends.
func (s *Server) Start(ctx context.Context) error {
	for i, addr := range []string{s.sc.GRPCAddr, s.sc.AdminAddr} {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			for _, open := range s.lis[:i] {
				open.Close()
			}
			return err
		}
		s.lis[i] = l
	}
	s.wg.Add(4)
	go func() { defer s.wg.Done(); s.grpc.Serve(s.lis[0]) }()
	go func() {
		defer s.wg.Done()
		if err := s.admin.Serve(s.lis[1]); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("admin server", "err", err)
		}
	}()
	go func() { defer s.wg.Done(); s.svc.SweepOwners(ctx) }()
	go func() { defer s.wg.Done(); s.svc.RunRepair(ctx) }()
	s.serving.Store(true)
	return nil
}

// Addrs returns the bound gRPC and admin addresses.
func (s *Server) Addrs() (grpcAddr, adminAddr string) {
	return s.lis[0].Addr().String(), s.lis[1].Addr().String()
}

// Stop goes NotReady, lets in-flight RPCs finish for up to 5s, waits for
// the running fan-outs (at most FanoutTimeout), stops Repair, then waits for
// the running notify steps (at most NotifyReadTimeout), sends the queued
// notifies (at most NotifyLinger + NotifyTimeout) and stops.
// ctx passed to Start must be cancelled too.
func (s *Server) Stop() {
	s.serving.Store(false)
	done := make(chan struct{})
	go func() { s.grpc.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.grpc.Stop()
	}
	s.svc.stopFanOuts()
	shut, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.admin.Shutdown(shut)
	s.wg.Wait() // Repair has ended
	s.svc.stopNotifies()
}

func (s *Server) observe(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	s.svc.m.RPCSeconds.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
	return resp, err
}
