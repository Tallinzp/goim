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

func TestParseFlagsNotify(t *testing.T) {
	cfg, _, o, err := parseFlags([]string{"-mongo-uri", "x"})
	if err != nil || o.gatewayAddrFormat != "%s.gateway.im.svc.cluster.local:9100" || cfg.InlineMax != 1024 || cfg.NotifyTimeout != time.Second {
		t.Fatalf("defaults: %q %d %v, err %v", o.gatewayAddrFormat, cfg.InlineMax, cfg.NotifyTimeout, err)
	}
	for flag, args := range map[string][]string{
		"-notify-inline-max":   {"-notify-inline-max", "0"},
		"-notify-inline-max ":  {"-notify-inline-max", "65281"}, // > 65,536 - 256
		"-notify-timeout":      {"-notify-timeout", "0s"},
		"-gateway-addr-format": {"-gateway-addr-format", "x:9100"},
	} {
		if _, _, _, err := parseFlags(append([]string{"-mongo-uri", "x"}, args...)); err == nil || !strings.Contains(err.Error(), strings.TrimSpace(flag)) {
			t.Errorf("%v: %v", args, err)
		}
	}
	if _, _, _, err := parseFlags([]string{"-mongo-uri", "x", "-notify-inline-max", "65280"}); err != nil {
		t.Errorf("65280: %v", err)
	}
}

func TestParseFlagsGatewayAddrFile(t *testing.T) {
	_, _, o, err := parseFlags([]string{"-mongo-uri", "x"})
	if err != nil || o.gatewayAddrFile != "" {
		t.Fatalf("default: %q, err %v", o.gatewayAddrFile, err)
	}
	_, _, o, err = parseFlags([]string{"-mongo-uri", "x", "-gateway-addr-file", "/tmp/kick.json"})
	if err != nil || o.gatewayAddrFile != "/tmp/kick.json" {
		t.Fatalf("-gateway-addr-file: %q, err %v", o.gatewayAddrFile, err)
	}
}

func TestParseFlagsMutexProfileFraction(t *testing.T) {
	_, _, o, err := parseFlags([]string{"-mongo-uri", "x"})
	if err != nil || o.mutexFraction != 0 {
		t.Fatalf("default: %d, %v", o.mutexFraction, err)
	}
	_, _, o, err = parseFlags([]string{"-mongo-uri", "x", "-mutex-profile-fraction", "5"})
	if err != nil || o.mutexFraction != 5 {
		t.Fatalf("5: %d, %v", o.mutexFraction, err)
	}
	if _, _, _, err = parseFlags([]string{"-mongo-uri", "x", "-mutex-profile-fraction", "-1"}); err == nil || !strings.Contains(err.Error(), "-mutex-profile-fraction") {
		t.Fatalf("-1: %v", err)
	}
}
