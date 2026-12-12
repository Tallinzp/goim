// Command loadgen puts load on a goim stack (Plan 6a2). It reads
// scripts/stack.sh's stack.env, starts -clients at -rate through a
// least-connections balancer from 127.0.0.2… (choices #69, #81), holds them,
// and serves the control API on -control (GET /stats, POST /kill, POST /mark,
// POST /up, GET /slo, GET /runtime, GET /clients; choice #84; sdk mode also
// POST /reset, POST /network-change and POST /ghost, Plan 6b3c) until
// SIGTERM, Ctrl-C or -duration.
// -down keeps gateways out of the balancer until POST /up (#93). The flood
// modes (garbage, slow-handshake, slow-auth; Plan 6b3a) log nothing in: they
// put a handshake flood or a slow-client flood beside another instance's
// legitimate clients, from their own -source-net. In sdk mode,
// -send-every turns on message traffic (plan 6c): each client sends one
// message every -send-every after its first sync, -one2one of them to a
// peer and the rest to its group of -group-size clients, with
// -body-bytes bodies; at the end it stops the traffic and checks every
// client for gaps (at most 30s). It then writes the result, the stats at
// that moment and every mark's SLO against -within, as JSON to -out, and only then stops every client: stopping 200k
// SDK clients can outlast the caller's wait, and the result must survive a
// SIGKILL during the teardown.
//
//	loadgen -env $STACK_DIR/stack.env -mode sdk -clients 2000 -rate 500 \
//	    -control 127.0.0.1:17005 -out loadgen.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Tallinzp/goim/internal/loadgen"
)

// endCheckTimeout bounds Runner.Finish, inside lg_stop's 60s wait.
const endCheckTimeout = 30 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(2)
	}
}

func run(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg loadgen.Config
	envPath := fs.String("env", "", "stack.env written by scripts/stack.sh (required)")
	fs.StringVar(&cfg.Mode, "mode", "light", "light (clientconn + shared pinger), sdk (one SDK client each), or a flood: garbage, slow-handshake, slow-auth")
	fs.IntVar(&cfg.Clients, "clients", 1000, "clients; client i logs in as <uid-prefix>-<i>; garbage: attempts in flight at most")
	fs.Float64Var(&cfg.Rate, "rate", 1000, "clients started per second; garbage: attempts per second")
	fs.StringVar(&cfg.UIDPrefix, "uid-prefix", "lg", "uid prefix, distinct per run")
	fs.IntVar(&cfg.UIDOffset, "uid-offset", 0, "client i logs in as <uid-prefix>-<uid-offset+i>")
	fs.IntVar(&cfg.Sources, "sources", 0, "source addresses 127.0.<source-net>.2…; 0: one per 5,000 connections per gateway (floods: 253)")
	fs.IntVar(&cfg.SourceNet, "source-net", 0, "third octet of the source addresses, one per instance on a stack; floods: required, 1–255")
	fs.StringVar(&cfg.SourceCIDR, "source-cidr", "", "source addresses from this IPv4 network's second host on instead of 127.0.<source-net>.2…, e.g. 198.18.0.0/24 (Tier 3)")
	fs.DurationVar(&cfg.PingEvery, "ping-every", 150*time.Second, "light: Ping interval (the gateway's -heartbeat)")
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "light: dial + handshake + Login per attempt; floods: dial, then the wait for the gateway's close")
	fs.IntVar(&cfg.Attempts, "light-attempts", 10, "light: login attempts before a client gives up (0.5-1.5s apart)")
	down := fs.String("down", "", "gateway ids out of the balancer until POST /up, comma-separated")
	fs.BoolVar(&cfg.Precompute, "precompute", false, "sdk: prepare each logged-in client's next handshake until the first mark (#106)")
	fs.DurationVar(&cfg.SendEvery, "send-every", 0, "sdk: each client sends one message every this long after its first sync, with auto-sync on; 0: no messaging")
	fs.Float64Var(&cfg.One2One, "one2one", 0.5, "sdk messaging: share of one-to-one sends; the rest go to the client's group")
	fs.IntVar(&cfg.GroupSize, "group-size", 10, "sdk messaging: clients per group, 2–500")
	fs.IntVar(&cfg.BodyBytes, "body-bytes", 100, "sdk messaging: message body bytes, 1–6144")
	control := fs.String("control", "", "control API listen address (none if empty)")
	duration := fs.Duration("duration", 0, "stop after this long (0: at SIGTERM)")
	within := fs.Duration("within", 30*time.Second, "SLO bound for the result's marks")
	out := fs.String("out", "", "result file (default: stdout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *envPath == "" {
		return errors.New("-env is required")
	}
	if cfg.Attempts < 1 {
		return errors.New("-light-attempts must be at least 1")
	}
	if *down != "" {
		cfg.Down = strings.Split(*down, ",")
	}
	env, err := loadgen.LoadEnv(*envPath)
	if err != nil {
		return err
	}
	r, err := loadgen.New(cfg, env)
	if err != nil {
		return err
	}
	switch cfg.Mode {
	case loadgen.ModeGarbage, loadgen.ModeSlowHandshake, loadgen.ModeSlowAuth:
		// A flood on 127.0.0.x would spend the legitimate instance's ports
		// per (source, gateway) pair (P6b3aI-3).
		if cfg.SourceNet == 0 {
			return errors.New("a flood mode needs -source-net 1–255, apart from the legitimate instance's")
		}
	}
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	// The runner has its own context, cancelled only once the result is
	// written: the result is the run as it stood, before any client stopped.
	runCtx, stopRun := context.WithCancel(context.Background())
	defer stopRun()
	if *control != "" {
		l, err := net.Listen("tcp", *control)
		if err != nil {
			return err
		}
		srv := &http.Server{Handler: r.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go srv.Serve(l)
		defer srv.Close()
		slog.Info("loadgen: control API", "addr", l.Addr().String())
	}
	slog.Info("loadgen: starting", "mode", cfg.Mode, "clients", cfg.Clients, "rate", cfg.Rate, "gateways", len(env.GatewayAddrs), "down", cfg.Down)
	done := make(chan struct{})
	go func() { r.Run(runCtx); close(done) }()
	<-ctx.Done()
	r.Finish(endCheckTimeout)
	err = writeResult(*out, r.Result(*within))
	stopRun()
	<-done
	return err
}

// writeResult writes res to path (stdout if empty), aside and renamed, so a
// reader never sees half a result.
func writeResult(path string, res loadgen.Result) error {
	doc, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	doc = append(doc, '\n')
	if path == "" {
		_, err = os.Stdout.Write(doc)
		return err
	}
	if err := os.WriteFile(path+".tmp", doc, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
