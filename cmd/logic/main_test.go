package main

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestDefaultFlagsAreValid(t *testing.T) {
	cfg, sc, o, err := parseFlags([]string{"-jwks-url", "http://account/jwks"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Store.LeaseTTL != 30*time.Second || sc.MaxConnectionAgeGrace != 30*time.Second || !o.redisCluster || o.redisReload != time.Second || o.redisReadTimeout != time.Second {
		t.Fatalf("defaults: %+v %+v %+v", cfg, sc, o)
	}
}

// A zero -redis-reload would be go-redis's 60s default (#139).
func TestRefusesZeroRedisReload(t *testing.T) {
	if _, _, _, err := parseFlags([]string{"-jwks-url", "x", "-redis-reload", "0s"}); err == nil || !strings.Contains(err.Error(), "-redis-reload") {
		t.Fatalf("-redis-reload 0s: %v", err)
	}
}

// A zero -redis-read-timeout would be go-redis's 5s default, a negative one
// no timeout at all (#140).
func TestRefusesNonPositiveRedisReadTimeout(t *testing.T) {
	for _, v := range []string{"0s", "-1s"} {
		if _, _, _, err := parseFlags([]string{"-jwks-url", "x", "-redis-read-timeout", v}); err == nil || !strings.Contains(err.Error(), "-redis-read-timeout") {
			t.Fatalf("-redis-read-timeout %s: %v", v, err)
		}
	}
}

// Both clients get the read and write timeout (#140) and the Cluster client
// the reload interval (#139).
func TestRedisClientTimeouts(t *testing.T) {
	_, _, o, err := parseFlags([]string{"-jwks-url", "x", "-redis", "127.0.0.1:1,127.0.0.1:2", "-redis-read-timeout", "700ms"})
	if err != nil {
		t.Fatal(err)
	}
	want := 64 + 10*runtime.GOMAXPROCS(0)
	c := newRedis(o, 64).(*redis.ClusterClient)
	defer c.Close()
	co := c.Options()
	if co.ReadTimeout != 700*time.Millisecond || co.WriteTimeout != 700*time.Millisecond || co.ClusterStateReloadInterval != time.Second {
		t.Fatalf("cluster: read %v write %v reload %v", co.ReadTimeout, co.WriteTimeout, co.ClusterStateReloadInterval)
	}
	if co.PoolSize != want {
		t.Fatalf("cluster: pool %d, want %d", co.PoolSize, want)
	}
	o.redisCluster = false
	s := newRedis(o, 64).(*redis.Client)
	defer s.Close()
	so := s.Options()
	if so.ReadTimeout != 700*time.Millisecond || so.WriteTimeout != 700*time.Millisecond {
		t.Fatalf("single: read %v write %v", so.ReadTimeout, so.WriteTimeout)
	}
	if so.PoolSize != want {
		t.Fatalf("single: pool %d, want %d", so.PoolSize, want)
	}
}

// The store bounds one master's Login/Logout group by the read timeout,
// with -workers slots per master (#145).
func TestStoreGroupFlags(t *testing.T) {
	cfg, _, _, err := parseFlags([]string{"-jwks-url", "x", "-workers", "5", "-redis-read-timeout", "700ms"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Store.GroupWorkers != 5 || cfg.Store.GroupTimeout != 700*time.Millisecond {
		t.Fatalf("store groups: workers %d timeout %v", cfg.Store.GroupWorkers, cfg.Store.GroupTimeout)
	}
}

// The test timing profile (Plan 5) scales intervals ~10× and keeps the ratios.
func TestScaledProfileFlags(t *testing.T) {
	_, _, _, err := parseFlags([]string{"-jwks-url", "x", "-lease-ttl", "3s", "-renew-interval", "1s",
		"-redis-failover", "1500ms", "-lease-cache", "100ms", "-sweep-interval", "500ms"})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRefusesBrokenRatio(t *testing.T) {
	_, _, _, err := parseFlags([]string{"-jwks-url", "x", "-lease-ttl", "3s", "-renew-interval", "1s", "-redis-failover", "2s"})
	if err == nil || !strings.Contains(err.Error(), "R2-O5") {
		t.Fatalf("lease TTL 3s with failover 2s + renew 1s: %v", err)
	}
	if err := run([]string{"-jwks-url", "x", "-max-conn-age-grace", "5s"}); err == nil {
		t.Fatal("run started with a grace below the Login timeout")
	}
}

// The race suite's flags (Plan 5b): Kick addresses from a file, faults on,
// and the intervals the timing profile scales that were not flags before.
func TestRaceSuiteFlags(t *testing.T) {
	cfg, _, o, err := parseFlags([]string{"-jwks-url", "x", "-kick-addr-file", "/tmp/kick.json", "-faults",
		"-kick-retry-spacing", "1s", "-kick-idle-timeout", "6s", "-sweep-batch", "50", "-delete-batch", "50",
		"-jwks-refresh", "30s", "-jwks-retry-empty", "500ms", "-jwks-unknown-kid", "3s"})
	if err != nil {
		t.Fatal(err)
	}
	if !o.faults || o.kickAddrFile != "/tmp/kick.json" || cfg.Kick.RetrySpacing != time.Second ||
		cfg.Kick.IdleTimeout != 6*time.Second || cfg.SweepBatch != 50 || cfg.DeleteBatch != 50 {
		t.Fatalf("parsed %+v %+v", cfg, o)
	}
	if o.jwks.URL != "x" || o.jwks.Refresh != 30*time.Second || o.jwks.RetryEmpty != 500*time.Millisecond ||
		o.jwks.UnknownKid != 3*time.Second || o.jwks.FetchTimeout != 5*time.Second {
		t.Fatalf("JWKS config %+v", o.jwks)
	}
	if _, _, _, err := parseFlags([]string{"-jwks-url", "x", "-jwks-unknown-kid", "0s"}); err == nil {
		t.Fatal("a zero unknown-kid interval was accepted")
	}
}
