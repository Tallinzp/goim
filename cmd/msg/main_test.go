package main

import (
	"strings"
	"testing"
	"time"
)

func TestParseFlagsDefaults(t *testing.T) {
	cfg, sc, o, err := parseFlags([]string{"-mongo-uri", "mongodb://x"})
	if err != nil {
		t.Fatal(err)
	}
	if sc.GRPCAddr != ":9200" || sc.AdminAddr != ":9090" {
		t.Fatalf("server: %+v", sc)
	}
	if cfg.OwnerTTL != 30*time.Second || cfg.OwnerCacheMax != 1_000_000 || cfg.SendTimeout != 3*time.Second || cfg.PullTimeout != 3*time.Second ||
		cfg.FanoutTimeout != time.Second {
		t.Fatalf("msg: %+v", cfg)
	}
	if o.mongoURI != "mongodb://x" || o.mongoDB != "goim" || o.store.Retention != 720*time.Hour ||
		o.redisAddrs != "127.0.0.1:6379" || !o.redisCluster || o.redisReadTimeout != time.Second {
		t.Fatalf("options: %+v", o)
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for flag, args := range map[string][]string{
		"-mongo-uri":          {},
		"-send-timeout":       {"-mongo-uri", "x", "-send-timeout", "0s"},
		"-owner-cache-max":    {"-mongo-uri", "x", "-owner-cache-max", "0"},
		"-redis-read-timeout": {"-mongo-uri", "x", "-redis-read-timeout", "0s"},
		"-retention":          {"-mongo-uri", "x", "-retention", "0s"},
		"-fanout-timeout":     {"-mongo-uri", "x", "-fanout-timeout", "0s"},
	} {
		if _, _, _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), flag) {
			t.Errorf("%s: %v", flag, err)
		}
	}
}

func TestParseFlagsFanoutTimeout(t *testing.T) {
	cfg, _, _, err := parseFlags([]string{"-mongo-uri", "x", "-fanout-timeout", "2s"})
	if err != nil || cfg.FanoutTimeout != 2*time.Second {
		t.Fatalf("FanoutTimeout %v, err %v", cfg.FanoutTimeout, err)
	}
}

func TestParseFlagsSyncAndReadTimeouts(t *testing.T) {
	cfg, _, _, err := parseFlags([]string{"-mongo-uri", "x", "-sync-timeout", "4s", "-read-timeout", "5s"})
	if err != nil || cfg.SyncTimeout != 4*time.Second || cfg.ReadTimeout != 5*time.Second {
		t.Fatalf("SyncTimeout %v ReadTimeout %v, err %v", cfg.SyncTimeout, cfg.ReadTimeout, err)
	}
	for _, f := range []string{"-sync-timeout", "-read-timeout"} {
		if _, _, _, err := parseFlags([]string{"-mongo-uri", "x", f, "0s"}); err == nil || !strings.Contains(err.Error(), f+" 0s") {
			t.Errorf("%s 0s: %v", f, err)
		}
	}
}
