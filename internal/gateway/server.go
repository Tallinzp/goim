package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/fault"
	"github.com/Tallinzp/goim/internal/pprofhttp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ServerConfig is where Logic is and what this pod listens on.
type ServerConfig struct {
	LogicTarget string // Login/Logout/Reconcile channel, round_robin over Logic pods
	LeaseTarget string // the dedicated lease channel (R1-O2)
	MsgTarget   string // Msg service, round_robin over msg pods (messaging core)
	KickAddr    string // Gateway service; Logic dials <pod>.gateway…:9100
	AdminAddr   string // /metrics, /healthz, /readyz
}

// DefaultServerConfig returns the ports Logic and its Kick client expect
// (roadmap choices #18, #22).
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		LogicTarget: "dns:///logic.im.svc.cluster.local:9000",
		LeaseTarget: "dns:///logic.im.svc.cluster.local:9001",
		MsgTarget:   "dns:///msg.im.svc.cluster.local:9200",
		KickAddr:    ":9100",
		AdminAddr:   ":9090",
	}
}

// server is the Gateway's process side: gRPC clients and servers, the
// background goroutines, readiness.
type server struct {
	registry    *prometheus.Registry
	readyChecks []func() error
	faults      *fault.Set // nil in production
	limits      limitSource
	limitsErr   error

	leaseOK atomic.Bool // the first GatewayLease succeeded
	logicUp atomic.Bool // the Logic channel has been connected once
	reqSeq  atomic.Uint64

	recon     *reconciler
	stopRecon context.CancelFunc
	stopLease func()        // Drain stops renewals before EpochEnded
	leaseDone chan struct{} // closed when runLease returns
	leaseC    pb.LeaseClient
	msgC      pb.MsgClient
	runCtx    context.Context // the base of forwarded calls; ends at Stop
	clients   []*grpc.ClientConn
	kick      *grpc.Server
	admin     *http.Server
	lis       [2]net.Listener
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// Start runs the self-check, dials Logic on two connections, opens the Kick
// and admin listeners and starts every background goroutine.
func (g *Gateway) Start(ctx context.Context, sc ServerConfig) error {
	g.limitsErr = checkLimits(g.cfg, g.limits, g.m)
	if g.limitsErr != nil {
		g.log.Error("limits self-check failed: staying NotReady", "err", g.limitsErr)
	}
	if c := conntrackCount(g.cfg.Limits.CountPath, g.limits); c != nil {
		if err := g.registry.Register(c); err != nil {
			g.log.Warn("nf_conntrack_count not exported", "err", err)
		}
	}
	for _, target := range []string{sc.LogicTarget, sc.LeaseTarget} {
		cc, err := g.dial(target)
		if err != nil {
			g.closeConns()
			return err
		}
		g.clients = append(g.clients, cc)
	}
	for i, addr := range []string{sc.KickAddr, sc.AdminAddr} {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			for _, open := range g.lis[:i] {
				open.Close()
			}
			g.closeConns()
			return err
		}
		g.lis[i] = l
	}
	mc, err := g.dialMsg(sc.MsgTarget)
	if err != nil {
		for _, open := range g.lis {
			open.Close()
		}
		g.closeConns()
		return err
	}
	g.clients = append(g.clients, mc)
	ctx, g.cancel = context.WithCancel(ctx)
	g.runCtx, g.msgC = ctx, pb.NewMsgClient(mc)
	logic := pb.NewLogicClient(g.clients[0])
	g.leaseC = pb.NewLeaseClient(g.clients[1])
	g.recon = newReconciler(g, logic)

	g.kick = grpc.NewServer()
	pb.RegisterGatewayServer(g.kick, kickServer{g: g})
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(g.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	pprofhttp.Register(mux)
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := g.Ready(); err != nil {
			http.Error(w, "not ready: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	if g.faults != nil {
		mux.Handle("/fault/", g.faults.Handler(func() any {
			kick, admin := g.Addrs()
			return faultInfo{Gateway: g.cfg.GatewayID, Epoch: strconv.FormatUint(g.cfg.Epoch, 10), Kick: kick, Admin: admin}
		}, map[string]func(){"reconcile": g.recon.Trigger}))
	}
	g.admin = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	g.goRun(func() { g.kick.Serve(g.lis[0]) })
	g.goRun(func() {
		if err := g.admin.Serve(g.lis[1]); err != nil && !errors.Is(err, http.ErrServerClosed) {
			g.log.Error("admin server", "err", err)
		}
	})

	g.goRun(func() { g.runTicker(ctx) })
	g.goRun(func() { g.watchLogic(ctx, g.clients[0]) })
	g.startLogin(ctx, logic)
	g.startLogout(ctx, logic)
	rctx, stop := context.WithCancel(ctx)
	g.stopRecon = stop
	g.goRun(func() { g.recon.run(rctx) })
	// On ctx, not rctx: the worker checks draining itself, so a queued item
	// is counted, not left.
	g.goRun(func() { g.recon.runMissing(ctx) })
	leaseStop := make(chan struct{})
	g.stopLease, g.leaseDone = sync.OnceFunc(func() { close(leaseStop) }), make(chan struct{})
	g.goRun(func() {
		defer close(g.leaseDone)
		g.runLease(ctx, leaseStop, g.leaseC, g.recon.Trigger)
	})
	return nil
}

// Addrs returns the bound Kick and admin addresses.
func (g *Gateway) Addrs() (kick, admin string) {
	return g.lis[0].Addr().String(), g.lis[1].Addr().String()
}

// Stop ends everything. Call Drain first for a graceful exit. Stop on a
// gateway that never started does nothing.
func (g *Gateway) Stop() {
	if g.cancel == nil {
		return
	}
	g.cancel()
	done := make(chan struct{})
	go func() { g.kick.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		g.kick.Stop()
	}
	shut, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	g.admin.Shutdown(shut)
	g.wg.Wait()
	g.recon.ends.Wait()
	g.closeConns()
}

func (g *Gateway) closeConns() {
	for _, cc := range g.clients {
		cc.Close()
	}
}

func (g *Gateway) goRun(f func()) {
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		f()
	}()
}

// Ready reports why the gateway must not get traffic yet, or nil (spec:
// Readiness): not draining, limits pass, the Logic channel connected, the
// first GatewayLease (on the lease channel) succeeded, and the transport's
// checks pass. The conditions latch: once Ready, a later Logic outage does not
// make the gateway NotReady, since every gateway would see it alike.
func (g *Gateway) Ready() error {
	switch {
	case g.draining.Load():
		return errors.New("draining")
	case g.limitsErr != nil:
		return g.limitsErr
	case !g.logicUp.Load():
		return errors.New("Logic channel not connected")
	case !g.leaseOK.Load():
		return errors.New("first GatewayLease has not succeeded")
	}
	for _, check := range g.readyChecks {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// watchLogic latches logicUp once the Logic channel is connected, and keeps
// the Ready gauge current.
func (g *Gateway) watchLogic(ctx context.Context, cc *grpc.ClientConn) {
	cc.Connect()
	for s := cc.GetState(); s != connectivity.Ready; s = cc.GetState() {
		if !cc.WaitForStateChange(ctx, s) {
			return
		}
	}
	g.logicUp.Store(true)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		ready := 0.0
		if g.Ready() == nil {
			ready = 1
		}
		g.m.Ready.Set(ready)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// runTicker advances every loop's wheel once per tick, through Execute
// (spec: Timers; gnet's engine-wide OnTick is not used). It wakes just after
// each whole tick of the gateway's clock, not on a free-running ticker whose
// phase would add up to another tick to every timer.
func (g *Gateway) runTicker(ctx context.Context) {
	t := time.NewTimer(untilNextTick(g.now()))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.advanceWheels()
			t.Reset(untilNextTick(g.now()))
		}
	}
}

func (g *Gateway) advanceWheels() {
	for _, ls := range g.loops.bound() {
		_ = ls.loop().Execute(func() { ls.wheel.advance(g.now()) })
	}
}

// dial opens a Logic channel: round_robin over the headless service's
// addresses, fail-fast RPCs, keepalive no faster than Logic's 10s MinTime.
func (g *Gateway) dial(target string) (*grpc.ClientConn, error) {
	return grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}),
		grpc.WithChainUnaryInterceptor(g.observeUnary, g.faultUnary),
		grpc.WithChainStreamInterceptor(g.observeStream, g.faultStream))
}

// dialMsg opens the msg channel: as dial, but without the fault
// interceptors, which are Logic's. It is not a readiness condition.
func (g *Gateway) dialMsg(target string) (*grpc.ClientConn, error) {
	return grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}),
		grpc.WithChainUnaryInterceptor(g.observeUnary))
}

// rpcCtx bounds a call to Logic and tags it with a request ID (at most 64
// bytes: epoch in hex, then a sequence number).
func (g *Gateway) rpcCtx(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	id := fmt.Sprintf("%016x-%d", g.cfg.Epoch, g.reqSeq.Add(1))
	return context.WithTimeout(metadata.AppendToOutgoingContext(ctx, "x-request-id", id), timeout)
}

func (g *Gateway) observeUnary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	start := time.Now()
	err := invoker(ctx, method, req, reply, cc, opts...)
	g.m.RPCSecs.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
	return err
}

// observeStream records the time to open a stream; per-entry Login latency
// is login_seconds.
func (g *Gateway) observeStream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	start := time.Now()
	s, err := streamer(ctx, desc, cc, method, opts...)
	g.m.RPCSecs.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
	return s, err
}
