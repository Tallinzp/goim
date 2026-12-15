// Command msg runs one msg pod (messaging core): the Msg service for the
// gateways, over MongoDB and SP1's Redis.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/Tallinzp/goim/internal/msg"
	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("msg: exit", "err", err)
		os.Exit(1)
	}
}

// opts are the flags that are not part of msg.Config or msg.ServerConfig.
type opts struct {
	mongoURI          string
	mongoDB           string
	store             msgstore.Config
	redisAddrs        string
	redisCluster      bool
	redisReadTimeout  time.Duration
	gatewayAddrFormat string
	gatewayAddrFile   string
	mutexFraction     int
}

func parseFlags(args []string) (msg.Config, msg.ServerConfig, opts, error) {
	cfg, sc := msg.DefaultConfig(), msg.DefaultServerConfig()
	o := opts{store: msgstore.DefaultConfig()}
	fs := flag.NewFlagSet("msg", flag.ContinueOnError)
	fs.StringVar(&sc.GRPCAddr, "grpc-addr", sc.GRPCAddr, "Msg gRPC listen address")
	fs.StringVar(&sc.AdminAddr, "admin-addr", sc.AdminAddr, "/metrics, /healthz, /readyz, /debug/pprof/ listen address")
	fs.StringVar(&o.mongoURI, "mongo-uri", "", "MongoDB connection string (required)")
	fs.StringVar(&o.mongoDB, "mongo-db", "goim", "MongoDB database")
	fs.DurationVar(&o.store.Retention, "retention", o.store.Retention, "message retention (exp = ts + retention)")
	fs.StringVar(&o.redisAddrs, "redis", "127.0.0.1:6379", "Redis address(es), comma-separated")
	fs.BoolVar(&o.redisCluster, "redis-cluster", true, "Redis Cluster (false: one node, for tests)")
	fs.DurationVar(&o.redisReadTimeout, "redis-read-timeout", time.Second, "Redis read and write timeout per command")
	fs.DurationVar(&cfg.OwnerTTL, "owner-ttl", cfg.OwnerTTL, "positive ownership cache entry life")
	fs.IntVar(&cfg.OwnerCacheMax, "owner-cache-max", cfg.OwnerCacheMax, "ownership cache entries")
	fs.DurationVar(&cfg.SendTimeout, "send-timeout", cfg.SendTimeout, "deadline of one Send: ownership check and transaction")
	fs.DurationVar(&cfg.PullTimeout, "pull-timeout", cfg.PullTimeout, "deadline of one Pull")
	fs.DurationVar(&cfg.SyncTimeout, "sync-timeout", cfg.SyncTimeout, "deadline of one Sync")
	fs.DurationVar(&cfg.ReadTimeout, "read-timeout", cfg.ReadTimeout, "deadline of one Read")
	fs.DurationVar(&cfg.FanoutTimeout, "fanout-timeout", cfg.FanoutTimeout, "deadline of one fan-out after a send; a miss is left to Repair")
	fs.StringVar(&o.gatewayAddrFormat, "gateway-addr-format", "%s.gateway.im.svc.cluster.local:9100", "gateway pod DNS name for notify, with %s for the pod name")
	fs.StringVar(&o.gatewayAddrFile, "gateway-addr-file", "", "JSON file mapping gateway id to address, read at each dial (stack.sh, make deploy; overrides -gateway-addr-format)")
	fs.IntVar(&cfg.InlineMax, "notify-inline-max", cfg.InlineMax, "largest message notified inline, in encoded bytes")
	fs.DurationVar(&cfg.NotifyTimeout, "notify-timeout", cfg.NotifyTimeout, "deadline of one Gateway.Notify batch")
	fs.IntVar(&o.mutexFraction, "mutex-profile-fraction", 0, "mutex profile: 1 in N contention events (0: off; runtime.SetMutexProfileFraction)")
	if err := fs.Parse(args); err != nil {
		return cfg, sc, o, err
	}
	var errs []error
	if o.mongoURI == "" {
		errs = append(errs, errors.New("-mongo-uri is required"))
	}
	for name, d := range map[string]time.Duration{"-retention": o.store.Retention, "-redis-read-timeout": o.redisReadTimeout,
		"-owner-ttl": cfg.OwnerTTL, "-send-timeout": cfg.SendTimeout, "-pull-timeout": cfg.PullTimeout,
		"-fanout-timeout": cfg.FanoutTimeout, "-sync-timeout": cfg.SyncTimeout, "-read-timeout": cfg.ReadTimeout, "-notify-timeout": cfg.NotifyTimeout} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s %v must be positive", name, d))
		}
	}
	if o.mutexFraction < 0 {
		errs = append(errs, fmt.Errorf("-mutex-profile-fraction %d must not be negative", o.mutexFraction))
	}
	if cfg.OwnerCacheMax <= 0 {
		errs = append(errs, fmt.Errorf("-owner-cache-max %d must be positive", cfg.OwnerCacheMax))
	}
	if maxInline := cfg.NotifyBatchBytes - 256; cfg.InlineMax <= 0 || cfg.InlineMax > maxInline {
		errs = append(errs, fmt.Errorf("-notify-inline-max %d must be in 1..%d", cfg.InlineMax, maxInline))
	}
	if !strings.Contains(o.gatewayAddrFormat, "%s") {
		errs = append(errs, fmt.Errorf("-gateway-addr-format %q must contain %%s", o.gatewayAddrFormat))
	}
	if err := errors.Join(errs...); err != nil {
		return cfg, sc, o, fmt.Errorf("config: %w", err)
	}
	return cfg, sc, o, nil
}

// newRedis is msg's Redis client: a Cluster client unless -redis-cluster is
// false (tests). A HGET after a failover gets MOVED, and go-redis reloads.
func newRedis(o opts) redis.UniversalClient {
	addrs := strings.Split(o.redisAddrs, ",")
	if !o.redisCluster {
		return redis.NewClient(&redis.Options{Addr: addrs[0], ReadTimeout: o.redisReadTimeout, WriteTimeout: o.redisReadTimeout})
	}
	return redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, ReadTimeout: o.redisReadTimeout, WriteTimeout: o.redisReadTimeout})
}

func run(args []string) error {
	cfg, sc, o, err := parseFlags(args)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if o.mutexFraction > 0 {
		runtime.SetMutexProfileFraction(o.mutexFraction)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := msg.NewMetrics(reg)
	o.store.OnRetry = m.TxnRetry

	client, err := mongo.Connect(options.Client().ApplyURI(o.mongoURI).SetMonitor(msgstore.CommandMonitor()))
	if err != nil {
		return fmt.Errorf("mongo: %w", err)
	}
	defer client.Disconnect(context.Background())
	ms := msgstore.New(client.Database(o.mongoDB), o.store)
	ictx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = ms.EnsureIndexes(ictx)
	cancel()
	if err != nil { // msg does not serve without its indexes
		return fmt.Errorf("mongo indexes: %w", err)
	}
	rdb := newRedis(o)
	defer rdb.Close()

	dial := msg.PodDNSDial(o.gatewayAddrFormat)
	if o.gatewayAddrFile != "" {
		dial = msg.FileDial(o.gatewayAddrFile)
	}
	svc := msg.New(cfg, store.New(rdb, store.DefaultConfig()), ms, m, dial)
	srv := msg.NewServer(svc, sc, reg)
	if err := srv.Start(ctx); err != nil {
		return err
	}
	g, a := srv.Addrs()
	slog.Info("msg: serving", "grpc", g, "admin", a)
	<-ctx.Done()
	slog.Info("msg: shutting down")
	srv.Stop()
	return nil
}
