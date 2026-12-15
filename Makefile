export CGO_ENABLED := 1

# Host ports for the Tier 2 Redis; unusual defaults avoid clashing with a local Redis.
export GOIM_REDIS_PORT ?= 16379
export GOIM_REDIS_REPLICA_PORT ?= 16380
# Port of the local one-node MongoDB replica set (make test-mongo-local).
export GOIM_MONGO_PORT ?= 27717

COMPOSE_REDIS := docker compose -f deploy/compose/redis-test.yml
TIER2_GUARD := test "$$GOIM_TEST_TIER" = 2 || { echo "Tier 2 host only: set GOIM_TEST_TIER=2"; exit 1; }

.PHONY: test test-race-suite test-scripts test-load-probe redis-server k8s-tools test-tier3 test-redis-local test-redis-cluster-local mongod test-mongo-local test-mongo-cluster-local test-local proto redis-up redis-down test-redis test-redis-cluster test-tier2 deploy deploy-down deploy-status deploy-logs deploy-token

# Tier 1a (dev machine): unit and Lua tests on in-process miniredis, race detector on.
test:
	go test -race -count=1 ./...

# Tier 1b (dev machine, before every commit): the race integration suite. It
# builds the binaries with -race and runs them as local processes, with a
# redis-server primary and replica per scenario (Plan 5b). GOIM_RACE_LOGS=dir
# keeps every scenario's logs.
test-race-suite:
	GOIM_RACE_SUITE=1 GOIM_REDIS_SERVER=$(REDIS_SERVER) go test -count=1 -timeout 30m ./internal/racetest/

# The Tier 2 and load-run scripts (Plans 6a1, 6a2), on any machine: lib.sh's
# guard, result.json, recording and host-setup checks, loadgen.sh's JSON
# readers, and a real stack.sh stack.
# Needs python3, curl and redis-server (make redis-server); the Tier 3
# tests (Plan 6d1) need the pinned kind and kubectl (make k8s-tools); the
# msg stack test (messaging core plan 6a) needs mongod and mongos (make
# mongod) and skips without them; so does the live part of the sampler
# (messaging core plan 6d1).
test-scripts: k8s-tools
	scripts/tier2/lib_test.sh
	scripts/tier3/lib_test.sh
	scripts/tier2/floods_test.sh
	scripts/tier2/reconnect_test.sh
	scripts/tier2/failover_test.sh
	scripts/tier2/gwconns_test.sh
	scripts/loadgen_test.sh
	STACK_REDIS_SERVER=$(REDIS_SERVER) scripts/stack_test.sh
	STACK_REDIS_SERVER=$(REDIS_SERVER) scripts/stack_cluster_test.sh
	STACK_REDIS_SERVER=$(REDIS_SERVER) scripts/stack_failover_test.sh
	STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/stack_msg_test.sh
	STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/stack_sample_test.sh
	GOIM_REDIS_SERVER=$(REDIS_SERVER) GOIM_MONGOD=$(MONGOD) scripts/deploy_test.sh

# The Tier 1a load probe (Plan 6a2, spec: ≤ 5k connections), on the dev
# machine: a 2-gateway stack.sh stack and cmd/loadgen, light then sdk with a
# gateway killed by loadgen, then sdk with messaging on a stack with msg and
# the sharded MongoDB (messaging core plan 6c). Not in make test (about 4.5
# minutes). Needs redis-server (make redis-server), mongod (make mongod),
# curl and python3.
test-load-probe:
	STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/load-probe.sh

# The race suite's Redis: redis-server on PATH, else the pinned 7.4.11 that
# make redis-server builds into .cache/redis (cc and make, no Docker).
REDIS_SERVER ?= $(or $(shell command -v redis-server 2>/dev/null),$(CURDIR)/.cache/redis/bin/redis-server)
redis-server:
	scripts/redis-build.sh .cache/redis

# The pinned kind and kubectl for Tier 3 (Plan 6d1), user-space binaries in
# .cache/k8s/bin, checked against their SHA-256; no root, no Docker needed.
k8s-tools:
	@scripts/k8s-tools.sh .cache/k8s >/dev/null

# Tier 1a on real Redis, on the dev machine: every test, including the ones
# that skip as "TODO: Tier 2 integration", against a local redis-server
# primary and replica (no Docker). The tests make test-redis runs on the Tier 2 host.
test-redis-local:
	scripts/redis-local.sh $(REDIS_SERVER) go test -race -count=1 ./...

# The same on a local Redis Cluster (P5bI-4, Plan 6c1): 3 masters and 3
# replicas from scripts/redis-cluster-local.sh, no Docker.
test-redis-cluster-local:
	scripts/redis-cluster-local.sh $(REDIS_SERVER) go test -race -count=1 ./...

# The store tests' MongoDB (messaging core plan 1): mongod on PATH, else the
# pinned 8.3.17 that make mongod fetches into .cache/mongodb (Linux x86-64;
# on macOS install mongod and put it on PATH).
MONGOD ?= $(or $(shell command -v mongod 2>/dev/null),$(CURDIR)/.cache/mongodb/bin/mongod)
mongod:
	scripts/mongo-fetch.sh .cache/mongodb

# Every test against a local one-node MongoDB replica set (no Docker); the
# MongoDB tests skip without it (GOIM_MONGO_URI unset).
test-mongo-local:
	scripts/mongo-local.sh $(MONGOD) go test -race -count=1 ./...

# The packages whose tests use internal/testmongo; add one here when its tests start to.
MONGO_TEST_PKGS := ./internal/msgstore/ ./internal/msg/ ./internal/sdk/ ./internal/loadgen/ ./internal/testmongo/...

# The MongoDB tests on a local sharded cluster (messaging core plan 6a): two
# shards and a config server set of GOIM_MONGO_MEMBERS mongod each (default
# 1) and mongos, from scripts/mongo-cluster-local.sh, with a local Redis; no
# Docker. -p 1: four MongoDB processes and race-built tests do not fit
# side by side on a 2GB box, and the single-shard test reads mongos's
# counters, which only one package at a time may move.
test-mongo-cluster-local:
	scripts/redis-local.sh $(REDIS_SERVER) scripts/mongo-cluster-local.sh $(MONGOD) go test -race -count=1 -p 1 $(MONGO_TEST_PKGS)

# Every test against both a local Redis primary and replica and a local
# MongoDB replica set (messaging core plan 2a); no Docker.
test-local:
	scripts/redis-local.sh $(REDIS_SERVER) scripts/mongo-local.sh $(MONGOD) go test -race -count=1 ./...

# Regenerate api/internalpb and api/clientpb from api/internal.proto and
# api/client.proto. Needs protoc 33.1 and the two pinned plugins (Plan 2,
# Task 1); the generated code is committed.
PROTOC ?= protoc
GOBIN_DIR := $(shell go env GOPATH)/bin
proto:
	PATH="$(GOBIN_DIR):$$PATH" $(PROTOC) --go_out=. --go_opt=module=github.com/Tallinzp/goim \
		--go-grpc_out=. --go-grpc_opt=module=github.com/Tallinzp/goim api/internal.proto api/client.proto

# Tier 2 host only: real Redis primary + replica for the tests that skip at Tier 1a.
redis-up:
	@$(TIER2_GUARD)
	$(COMPOSE_REDIS) up -d --wait

redis-down:
	$(COMPOSE_REDIS) down

test-redis:
	@$(TIER2_GUARD)
	GOIM_TEST_REDIS=127.0.0.1:$(GOIM_REDIS_PORT) GOIM_TEST_REDIS_REPLICA=127.0.0.1:$(GOIM_REDIS_REPLICA_PORT) go test -race -count=1 ./...

# Tier 2 host: every test on the pinned 7.4.11 as a Redis Cluster (P5bI-4).
test-redis-cluster:
	@$(TIER2_GUARD)
	scripts/redis-cluster-local.sh $(REDIS_SERVER) go test -race -count=1 ./...

# Tier 2 scenario entry point (spec: automation contract). The caller sets
# GOIM_TEST_TIER (P5bI-5), e.g. GOIM_TEST_TIER=2 make test-tier2 SCENARIO=race;
# scenarios: store, race, foundation, msgstack, smoke, capacity, gwloss, slowlogic, floods, reconnect, probe (read-only, no guard).
# The script's exit code is 0 (pass), 1 (a check failed or the run stopped
# early) or 2 (host refused); make exits 2 on any failure, so the recipe
# prints the script's code. Automation that needs it runs the script directly.
test-tier2:
	@scripts/tier2/$(SCENARIO).sh; rc=$$?; [ $$rc -eq 0 ] || { echo "test-tier2: $(SCENARIO) exited $$rc" >&2; exit $$rc; }

# Tier 3 scenario entry point (spec: Automation contract, Tier 3 target), on
# the Tier 2 host with Docker: GOIM_TEST_TIER=3 make test-tier3 SCENARIO=smoke
# TARGET=local. TARGET=cloud is refused until a cloud cluster exists.
# Scenarios: smoke (Plan 6d1). Exit codes as test-tier2's.
test-tier3:
	@TARGET=$(TARGET) scripts/tier3/$(SCENARIO).sh; rc=$$?; [ $$rc -eq 0 ] || { echo "test-tier3: $(SCENARIO) exited $$rc" >&2; exit $$rc; }

# A single-node stack for a real client app, on Ubuntu or macOS (scripts/deploy.sh,
# README: Run a node on your machine). Data and keys live in $GOIM_HOME (~/.goim).
# Redis: on PATH, else the one make redis-server builds. MongoDB: the same, make mongod.
DEPLOY_REDIS := $(if $(wildcard $(REDIS_SERVER)),GOIM_REDIS_SERVER=$(REDIS_SERVER))
DEPLOY_MONGOD := $(if $(wildcard $(MONGOD)),GOIM_MONGOD=$(MONGOD))

deploy:
	$(DEPLOY_REDIS) $(DEPLOY_MONGOD) scripts/deploy.sh up

# FORCE=1 sends SIGKILL to a process that does not stop in time.
deploy-down:
	FORCE=$(FORCE) scripts/deploy.sh down

deploy-status:
	scripts/deploy.sh status

# NAME is one of redis, mongod, devtoken, logic, msg, gateway (default: all).
deploy-logs:
	scripts/deploy.sh logs $(NAME)

# make deploy-token USER_ID=alice: a login token for the app.
deploy-token:
	@test -n "$(USER_ID)" || { echo "USER_ID=<uid> is required"; exit 2; }
	@scripts/deploy.sh token "$(USER_ID)"
