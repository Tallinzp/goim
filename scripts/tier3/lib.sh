# shellcheck shell=bash
# lib.sh: what Tier 3 TARGET=local scenarios share (Plan 6d1, #149, #150):
# gateway and Logic in a kind cluster on the Tier 2 host, the Redis Cluster
# and loadgen on the host. Source it after scripts/tier2/lib.sh, stack.sh
# and loadgen.sh, then t3_init SCENARIO, t3_build, t3_cluster_up,
# t3_redis_up, t3_deploy, t3_probes, t3_sources N (each below).
# Settings: TARGET (local; cloud is refused until a cloud cluster exists),
# TIER3_SCALE (default 0.15: the per-gateway cap is 250k x scale).
# A scenario sets T3_SPARE=1 before t3_cluster_up for the spare gateway
# node (Plan 6d3, #154.1).

T3_CLUSTER=goim-t3
T3_NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
# The probe image is busybox's file system imported as a new local image.
# kind load cannot import the pulled busybox from Docker's containerd store
# (a blob is missing), and a "FROM busybox" build is the same image
# (6d1 host runs 2 and 3). An imported image holds only local content.
T3_PROBE_BASE=busybox:1.37.0
T3_PROBE_IMAGE=goim-probe:tier3
T3_NODEPORT=30800
T3_SOURCE_CIDR=198.18.0.0/24
# Gateway node k on one Zen 5c core, both SMT siblings (#150.1); the
# control plane and the Logic node share T2_CPUS_LOGIC with Redis.
T3_GW_CPUS=(4,16 5,17 6,18 7,19 8,20 9,21)
T3_NOT_COVERED=("the real NLB's RST/FIN pass-through, flow-hash spreading and deregistration delay"
  "cloud network latency" "the 1M absolute scale")

# t3_cap SCALE: the per-gateway cap 250,000 x SCALE, rounded; fails unless
# 0 < SCALE <= 1.
t3_cap() {
  awk -v s="$1" 'BEGIN { if (s !~ /^(0|1)?(\.[0-9]+)?$/ || s + 0 <= 0 || s + 0 > 1) exit 1; printf "%d\n", 250000 * s + 0.5 }'
}

t3_init() {
  T2_TIER=3
  t2_init "$1"
  case ${TARGET:-} in
    local) ;;
    cloud) t2_refuse "refused: TARGET=cloud needs a cloud cluster, which does not exist yet (spec: Tier 3 target)" ;;
    *) t2_refuse "refused: set TARGET=local or TARGET=cloud, e.g. GOIM_TEST_TIER=3 make test-tier3 SCENARIO=$1 TARGET=local" ;;
  esac
  T3_SCALE=${TIER3_SCALE:-0.15}
  T3_CAP=$(t3_cap "$T3_SCALE") || t2_refuse "refused: TIER3_SCALE=$T3_SCALE, want 0 < scale <= 1"
  t2_field target '"local"'
  t2_field scale "$T3_SCALE"
  t2_not_covered "${T3_NOT_COVERED[@]}"
  t2_need docker curl python3 sudo
  sudo -n -l /usr/local/sbin/goim-srcaddr >/dev/null 2>&1 || t2_refuse "refused: sudo -n /usr/local/sbin/goim-srcaddr is not allowed (run once: sudo scripts/tier2/host-setup.sh)"
  docker info >/dev/null 2>&1 || t2_refuse "refused: docker info fails (is the daemon up and usable without sudo?)"
  K8S_NODE_IMAGE=$T3_NODE_IMAGE scripts/k8s-tools.sh .cache/k8s >"$T2_OUT/k8s-tools.log" 2>&1 || t2_refuse "refused: scripts/k8s-tools.sh failed, see $T2_OUT/k8s-tools.log"
  PATH=$PWD/.cache/k8s/bin:$PATH
  # kind writes the context to the run's kubeconfig, not ~/.kube/config.
  export KUBECONFIG=$T2_OUT/kubeconfig STACK_DIR=$T2_OUT/stack STACK_PIN=1
}

# t3_build: host binaries; the image goim:tier3 (static, #150.5).
t3_build() {
  stack_build || return 1
  mkdir -p "$T2_OUT/image"
  CGO_ENABLED=0 go build -trimpath -o "$T2_OUT/image/" ./cmd/gateway ./cmd/logic ./cmd/nodeguard || return 1
  docker build -q -t goim:tier3 -f deploy/k8s/Dockerfile "$T2_OUT/image" || return 1
  docker image inspect "$T3_PROBE_BASE" >/dev/null 2>&1 || docker pull -q --platform linux/amd64 "$T3_PROBE_BASE" || return 1
  local cid
  cid=$(docker create --platform linux/amd64 "$T3_PROBE_BASE") || return 1
  docker export "$cid" | docker import -c 'ENV PATH=/bin:/usr/bin:/sbin:/usr/sbin' - "$T3_PROBE_IMAGE" >/dev/null
  local rc=$?
  docker rm "$cid" >/dev/null
  return "$rc"
}

# t3_stop WHAT LOG: stops the run (exit 1) after a setup step failed; the
# report and result.json name the step, and the report shows LOG's tail.
t3_stop() {
  T3_STOP_WHAT=$1 T3_STOP_LOG=$2
  t2_field stopped_at "$(t2_json_str "$1")"
  echo "$1 failed, see $2" >&2
  exit 1
}

# t3_kind_config FILE: kind.yaml, plus the spare node (kind-spare.yaml)
# when T3_SPARE=1, then the spare Logic node (kind-logic-spare.yaml) when
# T3_LOGIC_SPARE=1, each after the workers before it.
t3_kind_config() {
  cat scripts/tier3/kind.yaml >"$1" || return 1
  [ "${T3_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-spare.yaml >>"$1" || return 1
  [ "${T3_LOGIC_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-logic-spare.yaml >>"$1"
}

# t3_cluster_up: a fresh cluster, nodes pinned before our pods start (the
# spare on the shared set). Sets T3_BRIDGE (the kind bridge) and T3_HOST
# (its address).
t3_cluster_up() {
  t2_on_exit 't3_cluster_down'
  kind delete cluster --name "$T3_CLUSTER" >/dev/null 2>&1
  t3_kind_config "$T2_OUT/kind.yaml" || return 1
  kind create cluster --name "$T3_CLUSTER" --image "$T3_NODE_IMAGE" --config "$T2_OUT/kind.yaml" --wait 0s || return 1
  local i=0 n
  for n in $(kubectl get nodes -l 'goim.io/role=gateway,!goim.io/spare' -o name | sort -V); do
    docker update --cpuset-cpus "${T3_GW_CPUS[i]}" "${n#node/}" >/dev/null || return 1
    i=$((i + 1))
  done
  [ "$i" -eq 6 ] || { echo "tier3: $i gateway nodes, want 6" >&2; return 1; }
  for n in $(kubectl get nodes -l 'goim.io/role!=gateway' -o name) $(kubectl get nodes -l goim.io/spare -o name); do
    docker update --cpuset-cpus "$T2_CPUS_LOGIC" "${n#node/}" >/dev/null || return 1
  done
  kind load docker-image --name "$T3_CLUSTER" goim:tier3 "$T3_PROBE_IMAGE" || return 1
  kubectl wait --for=condition=Ready nodes --all --timeout=300s >/dev/null || return 1
  local id
  id=$(docker network inspect kind -f '{{.Id}}') || return 1
  T3_BRIDGE=br-${id:0:12}
  T3_HOST=$(ip -4 -o addr show dev "$T3_BRIDGE" | awk '{ split($4, a, "/"); if (a[1] !~ /^198\.18\.0\./) { print a[1]; exit } }')
  [ -n "$T3_HOST" ] || { echo "tier3: no IPv4 address on $T3_BRIDGE" >&2; return 1; }
}

# t3_cluster_down: logs and events, then the cluster, aliases and Redis.
t3_cluster_down() {
  local p
  mkdir -p "$STACK_DIR/logs/k8s"
  kubectl --request-timeout=20s get events -A --sort-by=.lastTimestamp >"$STACK_DIR/logs/k8s/events.txt" 2>&1
  for p in $(kubectl --request-timeout=20s -n im get pods -o name 2>/dev/null); do
    kubectl --request-timeout=20s -n im logs "$p" >"$STACK_DIR/logs/k8s/${p#pod/}.log" 2>&1
  done
  kind delete cluster --name "$T3_CLUSTER"
  [ -n "${T3_BRIDGE:-}" ] && sudo -n /usr/local/sbin/goim-srcaddr del "$T3_BRIDGE"
  stack_down
}

# t3_redis_up: the Cluster, also on T3_HOST; sets T3_REDIS_ADDRS.
t3_redis_up() {
  local base=${STACK_PORT_BASE:-17000} j
  mkdir -p "$STACK_DIR/logs" "$STACK_DIR/redis"
  # Exported for the whole run: a node restarted later keeps this address.
  export REDIS_CLUSTER_HOST=$T3_HOST STACK_REDIS=cluster
  stack_redis_cluster_up "$STACK_REDIS_SERVER" "$T2_CPUS_LOGIC" || return 1
  T3_REDIS_ADDRS=""
  for j in 0 1 2 3 4 5; do T3_REDIS_ADDRS+="${T3_REDIS_ADDRS:+,}$T3_HOST:$((base + 20 + j))"; done
}

# t3_overlay DIR REDIS_ADDRS MAX_CONNS: the run's kustomization: the local
# overlay (by a relative path; kustomize refuses an absolute one), the
# goim-config values, DIR/keys/jwks.json as jwks-fallback (no JWKS URL:
# Logic runs on the fallback set). Not the Secret noise-keys: kustomize
# drops a data key named 1, the key_id file name (t3_deploy makes it).
t3_overlay() {
  cat >"$1/kustomization.yaml" <<YAML
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: im
resources:
  - $(realpath --relative-to="$1" deploy/k8s/overlays/local)
configMapGenerator:
  - name: goim-config
    literals:
      - REDIS_ADDRS=$2
      - JWKS_URL=
      - MAX_CONNS=$3
  - name: jwks-fallback
    files:
      - jwks.json=keys/jwks.json
YAML
}

# t3_deploy: new keys, the run overlay, apply, rollout; sets T3_NOISE_PUBLIC.
t3_deploy() {
  local k=$T2_OUT/k8s
  mkdir -p "$k/keys"
  T3_NOISE_PUBLIC=$("$STACK_DIR/bin/gateway" noise-keygen -key-id 1 -out "$k/keys/noise-1") || return 1
  T3_NOISE_PUBLIC=${T3_NOISE_PUBLIC##* public }
  "$STACK_DIR/bin/devtoken" keygen -kid k1 -out "$k/keys/jwt.jwk" || return 1
  "$STACK_DIR/bin/devtoken" jwks -out "$k/keys/jwks.json" "$k/keys/jwt.jwk" || return 1
  t3_overlay "$k" "$T3_REDIS_ADDRS" "$T3_CAP"
  kubectl kustomize "$k" >"$k/rendered.yaml" || return 1
  kubectl -n im create secret generic noise-keys --from-file=1="$k/keys/noise-1" --dry-run=client -o yaml >"$k/noise-keys.yaml" || return 1
  # In order: the Namespace (kustomize puts it first), then the Secret.
  kubectl apply -f "$k/rendered.yaml" -f "$k/noise-keys.yaml" >"$k/apply.log" || return 1
  kubectl -n im rollout status statefulset/gw --timeout=300s && kubectl -n im rollout status deployment/logic --timeout=300s &&
    kubectl -n im rollout status deployment/nodeguard --timeout=120s
}

# t3_probes: a busybox pod in monitoring (admitted to 9090, #85) and in
# goim-other (not), on the Logic node (the others are tainted).
t3_probes() {
  local ns
  for ns in monitoring goim-other; do
    kubectl create namespace "$ns" >/dev/null &&
      kubectl -n "$ns" run probe --image="$T3_PROBE_IMAGE" --image-pull-policy=Never --restart=Never --command -- sleep 86400 >/dev/null || return 1
  done
  for ns in monitoring goim-other; do
    kubectl -n "$ns" wait --for=condition=Ready pod/probe --timeout=120s >/dev/null || return 1
  done
}

t3_exec() { local ns=$1; shift; timeout 20 kubectl -n "$ns" exec probe -- "$@"; }
# T3_TCP: run in a probe as sh -c "$T3_TCP" IP PORT; exit 0 when the TCP
# connect succeeds. busybox nc may be the small one (no -z, waits for the
# server to close), so: stdin stays open, and nc alive after its 3s
# connect timeout means connected.
T3_TCP='sleep 6 | nc -w 3 "$0" "$1" >/dev/null 2>&1 & p=$!; sleep 4; kill $p 2>/dev/null && exit 0; wait $p'
t3_metrics() { t3_exec monitoring wget -q -T 5 -O - "http://$1:9090/metrics"; }

# t3_sources N: N aliases (goim-srcaddr); stack.env names one target, the
# Logic node's NodePort, where IPVS picks the gateway (#150.2). Sets T3_LB.
t3_sources() {
  sudo -n /usr/local/sbin/goim-srcaddr add "$T3_BRIDGE" "$1" || return 1
  T3_LB=$(kubectl get nodes -l 'goim.io/role=logic,!goim.io/logic-spare' -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'):$T3_NODEPORT
  cat >"$STACK_DIR/stack.env" <<ENV
GATEWAY_ADDRS=$T3_LB
GATEWAY_IDS=lb
NOISE_KEY_ID=1
NOISE_PUBLIC=$T3_NOISE_PUBLIC
JWT_KEY=$T2_OUT/k8s/keys/jwt.jwk
ENV
}

# t3_ipvs PROC_NET_IP_VS ADDR: the IPVS service for ADDR (IP:PORT) in a
# /proc/net/ip_vs listing: {"scheduler", "servers", "live" (weight > 0; a
# terminated endpoint stays at weight 0 while closed connections age out),
# "active": [ActiveConn
# per real server]}, or null.
t3_ipvs() {
  python3 - "$1" "$2" <<'PY'
import json, socket, struct, sys
ip, port = sys.argv[2].rsplit(":", 1)
want = "%08X:%04X" % (struct.unpack("!I", socket.inet_aton(ip))[0], int(port))
svc = cur = None
for line in open(sys.argv[1]):
    f = line.split()
    if len(f) >= 3 and f[0] in ("TCP", "UDP"):
        cur = {"scheduler": f[2], "servers": 0, "live": 0, "active": []} if f[:2] == ["TCP", want] else None
        svc = svc or cur
    elif cur is not None and len(f) >= 6 and f[0] == "->":
        cur["servers"] += 1
        cur["live"] += int(f[3]) > 0
        cur["active"].append(int(f[4]))
print(json.dumps(svc))
PY
}

# t3_balance COUNTS: from "NAME=N" words, {"total", "mean", "max_dev_pct",
# "ok"}: ok when every count is within 10% of the mean (#150.3; R5S-O4's
# 10% on a least-connections LB); null without counts or with a non-number.
t3_balance() {
  python3 - "$@" <<'PY'
import json, sys
try:
    c = {k: int(v) for k, v in (a.split("=", 1) for a in sys.argv[1:])}
except ValueError:
    c = {}
if not c:
    print("null"); sys.exit()
mean = sum(c.values()) / len(c)
dev = max(abs(v - mean) for v in c.values()) / mean * 100 if mean else 100.0
print(json.dumps({"counts": c, "total": sum(c.values()), "mean": round(mean, 1),
                  "max_dev_pct": round(dev, 2), "ok": mean > 0 and dev <= 10}))
PY
}

# ---- The rolling restart (Plan 6d2, #152) ----

# T3_SAMPLER: run in the monitoring probe as sh -c "$T3_SAMPLER" SECONDS:
# for SECONDS, about once a second, a "T <unix s>" line, then each
# gateway's counters as "gw-k <sample line>". Read by pod DNS name: the
# headless Service publishes NotReady pods, so a draining pod is read
# too. The six reads run at once, each into its own file (/tmp/s0..5), and
# the files are printed together: lines of two pods never mix.
T3_SAMPLER='end=$(($(date +%s) + $0)); while [ "$(date +%s)" -lt "$end" ]; do echo "T $(date +%s)" || exit; for k in 0 1 2 3 4 5; do (wget -q -T 2 -O - "http://gw-$k.gateway.im.svc.cluster.local:9090/metrics" 2>/dev/null | grep -E "^(goim_gateway_(connections|admission_rejects_total|closes_total|kicks_total|ready|handshakes_total)|process_start_time_seconds)[{ ]" | sed "s/^/gw-$k /" >/tmp/s$k) & done; wait; cat /tmp/s0 /tmp/s1 /tmp/s2 /tmp/s3 /tmp/s4 /tmp/s5; sleep 1; done'

# t3_sample_start FILE SECONDS: T3_SAMPLER in the background into FILE.
t3_sample_start() {
  kubectl -n monitoring exec probe -- sh -c "$T3_SAMPLER" "$2" >"$1" 2>"$1.err" &
  T3_SAMPLER_PID=$!
}
# t3_sample_wait FILE SECONDS: until FILE has a process start line of all 6
# gateways, so the sampler has read every old process; fails after SECONDS.
t3_sample_wait() {
  local i
  for i in $(seq "$2"); do
    [ "$(grep -o '^gw-[0-5] process_start_time_seconds ' "$1" 2>/dev/null | sort -u | wc -l)" -ge 6 ] && return 0
    sleep 1
  done
  return 1
}
t3_sample_stop() {
  [ -n "${T3_SAMPLER_PID:-}" ] || return 0
  kill "$T3_SAMPLER_PID" 2>/dev/null
  wait "$T3_SAMPLER_PID" 2>/dev/null
  T3_SAMPLER_PID=""
}

# t3_host_sample NODE: one round of the host's view: "T <unix s>", a line
# "POD|name|uid|ip|ready|deletionTimestamp" per gateway pod, and NODE's
# /proc/net/ip_vs as it is.
t3_host_sample() {
  echo "T $(date +%s)"
  kubectl -n im get pods -l app=gateway -o jsonpath='{range .items[*]}POD|{.metadata.name}|{.metadata.uid}|{.status.podIP}|{.status.containerStatuses[0].ready}|{.metadata.deletionTimestamp}{"\n"}{end}'
  docker exec "$1" cat /proc/net/ip_vs
}

# t3_steps HOST METRICS LB SETTLE: a restart from t3_host_sample's rounds
# (HOST) and T3_SAMPLER's (METRICS), LB the client Service (IP:PORT). A
# step is a pod whose uid went deleting; per step: when (t_s from the first
# round), drain_s (until the old uid is gone), ready_s (until the new uid
# is Ready), lb_out_s (until IPVS gives the old address weight 0 or drops
# it; a round without the service in its ip_vs is skipped, null when
# none has it), lb_before (the old address's weight in the last round with
# the service before the deletion, null if none; recorded, not gated),
# drain_samples (the old process's samples from the deletion on),
# late_rejects (its draining rejects from SETTLE s after the deletion on),
# late_ipvs (rounds from then on with weight > 0), late_samples (the old
# process's samples from then on; recorded, not gated),
# kicks_closed and drain_closes (the old process's, during its drain), each
# pod's online count at the step's start and end (the next step's start, or
# the last round), each pod's refusals in the step by reason (admission
# rejects but draining, the limiter's no_slot and no_token), and the fresh
# pod (the fewest online at the start, not the one restarted): its start,
# end, peak admission rate (online per second between samples) and fill_s
# (until 90% of its end). Also max_open (handshake + auth_pending + online,
# the most in any sample) and end_counts per pod.
t3_steps() {
  python3 - "$@" <<'PY'
import json, socket, struct, sys
host, met, lb, settle = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
ip, port = lb.rsplit(":", 1)
want = "%08X:%04X" % (struct.unpack("!I", socket.inet_aton(ip))[0], int(port))
rounds, cur, insvc = [], None, False
for line in open(host):
    f = line.split()
    if len(f) == 2 and f[0] == "T":
        cur, insvc = {"t": int(f[1]), "pods": {}, "ipvs": {}, "svc": False}, False
        rounds.append(cur)
    elif cur is None or not f:
        continue
    elif line.startswith("POD|"):
        p = line.rstrip("\n").split("|")
        cur["pods"][p[1]] = {"uid": p[2], "ip": p[3], "ready": p[4] == "true", "deleting": p[5] != ""}
    elif f[0] in ("TCP", "UDP"):
        insvc = f[:2] == ["TCP", want]
        cur["svc"] = cur["svc"] or insvc
    elif insvc and f[0] == "->" and len(f) >= 6:
        a = socket.inet_ntoa(struct.pack("!I", int(f[1].split(":")[0], 16)))
        cur["ipvs"][a] = int(f[3])
series, now = {}, None
for line in open(met):
    f = line.split()
    if len(f) == 2 and f[0] == "T":
        now = int(f[1])
    elif now is not None and len(f) == 3:
        s = series.setdefault(f[0], [])
        if not s or s[-1]["t"] != now:
            s.append({"t": now})
        try:
            s[-1][f[1]] = float(f[2])
        except ValueError:
            pass
for s in series.values():
    for x in s:
        x["start"] = x.get("process_start_time_seconds")
ON = 'goim_gateway_connections{state="online"}'
def at(pod, t):
    xs = [x for x in series.get(pod, []) if x["t"] <= t]
    return xs[-1] if xs else None
def online(pod, t):
    x = at(pod, t)
    return int(x.get(ON, 0)) if x else None
def delta(pod, key, a, b):
    n = 0
    for st in {x["start"] for x in series.get(pod, []) if a <= x["t"] <= b}:
        xs = [x for x in series[pod] if x["start"] == st]
        base = [x for x in xs if x["t"] <= a]
        last = [x for x in xs if x["t"] <= b]
        n += last[-1].get(key, 0) - (base[-1].get(key, 0) if base else 0)
    return int(n)
REFUSE = ["at_capacity", "pending_mem", "handshake_rate", "login_queue", "handshake_timeout", "auth_timeout", "bad_version", "noise_unknown_key"]
def refused(pod, a, b):
    r = {k: delta(pod, 'goim_gateway_admission_rejects_total{reason="%s"}' % k, a, b) for k in REFUSE}
    r.update({k: delta(pod, 'goim_gateway_handshakes_total{result="%s"}' % k, a, b) for k in ("no_slot", "no_token")})
    return {k: v for k, v in r.items() if v}
uids = {}
for r in rounds:
    for name, p in r["pods"].items():
        u = uids.setdefault(p["uid"], {"pod": name, "ip": "", "first": r["t"], "last": r["t"], "del": None, "ready": None})
        u["last"], u["ip"] = r["t"], p["ip"] or u["ip"]
        if p["deleting"] and u["del"] is None:
            u["del"] = r["t"]
        if p["ready"] and u["ready"] is None:
            u["ready"] = r["t"]
olds = sorted((u for u in uids.values() if u["del"] is not None), key=lambda u: u["del"])
pods = sorted({n for r in rounds for n in r["pods"]} | set(series))
t_first = rounds[0]["t"] if rounds else 0
t_last = max([rounds[-1]["t"] if rounds else 0] + [s[-1]["t"] for s in series.values()])
steps = []
for i, o in enumerate(olds):
    a, b = o["del"], olds[i + 1]["del"] if i + 1 < len(olds) else t_last
    new = next((u for u in uids.values() if u["pod"] == o["pod"] and u["first"] > a), None)
    old = at(o["pod"], a)
    st = old["start"] if old else None
    xs = [x for x in series.get(o["pod"], []) if x["start"] == st and x["t"] >= a]
    late = [x for x in xs if x["t"] >= a + settle]
    R = 'goim_gateway_admission_rejects_total{reason="draining"}'
    lr = int(max(x.get(R, 0) for x in xs) - late[0].get(R, 0)) if late else 0
    seen = [r for r in rounds if r["svc"]]
    gone = [r["t"] for r in seen if a <= r["t"] and r["ipvs"].get(o["ip"], 0) == 0]
    before = [r for r in seen if r["t"] < a]
    late_ipvs = sum(1 for r in seen if a + settle <= r["t"] <= o["last"] and r["ipvs"].get(o["ip"], 0) > 0)
    def drained(key):
        return int(max(x.get(key, 0) for x in xs) - old.get(key, 0)) if xs and old else None
    others = [p for p in pods if p != o["pod"] and online(p, a) is not None]
    fresh = min(others, key=lambda p: online(p, a)) if others else None
    fr = None
    if fresh:
        fx = [x for x in series[fresh] if a <= x["t"] <= b]
        rate = max([(y.get(ON, 0) - x.get(ON, 0)) / (y["t"] - x["t"]) for x, y in zip(fx, fx[1:])
                    if y["t"] > x["t"] and x["start"] == y["start"]] or [0])
        end = online(fresh, b)
        fill = next((x["t"] - a for x in fx if end and x.get(ON, 0) >= 0.9 * end), None)
        fr = {"pod": fresh, "start": online(fresh, a), "end": end, "peak_rate": round(rate, 1), "fill_s": fill}
    steps.append({"pod": o["pod"], "t_s": a - t_first, "drain_s": o["last"] - a,
                  "ready_s": new["ready"] - a if new and new["ready"] else None,
                  "lb_out_s": gone[0] - a if gone else None, "lb_before": before[-1]["ipvs"].get(o["ip"], 0) if before else None,
                  "drain_samples": len(xs), "late_rejects": lr, "late_ipvs": late_ipvs, "late_samples": len(late),
                  "kicks_closed": drained('goim_gateway_kicks_total{result="closed"}'),
                  "drain_closes": drained('goim_gateway_closes_total{reason="drain"}'),
                  "counts_start": {p: online(p, a) for p in pods}, "counts_end": {p: online(p, b) for p in pods},
                  "refused": {p: r for p, r in ((p, refused(p, a, b)) for p in pods) if r}, "fresh": fr})
STATES = ["handshake", "auth_pending", "online"]
max_open = {p: int(max([sum(x.get('goim_gateway_connections{state="%s"}' % k, 0) for k in STATES) for x in series.get(p, [])] or [0])) for p in pods}
print(json.dumps({"steps": steps, "max_open": max_open, "end_counts": {p: online(p, t_last) for p in pods}}))
PY
}

# t3_conntrack FILE: `conntrack -S` (one cpu=N line of key=value counters
# per CPU) summed over the CPUs, plus a line entries=N (`conntrack -C`);
# null without both. (The kind node has no /proc/net/stat/nf_conntrack.)
t3_conntrack() {
  python3 - "$1" <<'PY'
import json, sys
out, cpus = {}, 0
try:
    for l in open(sys.argv[1]):
        kv = dict(w.split("=", 1) for w in l.split())
        if "entries" in kv and len(kv) == 1:
            out = {"entries": int(kv["entries"]), **out}
        elif "cpu" in kv:
            cpus += 1
            for k, v in kv.items():
                if k != "cpu":
                    out[k] = out.get(k, 0) + int(v)
        else:
            raise ValueError
    if not cpus or "entries" not in out:
        raise ValueError
    print(json.dumps(out))
except ValueError:
    print("null")
PY
}

# t3_drain_patch add|remove WINDOW: the JSON patch that adds
# -drain-window=WINDOW as the gateway's second argument, or removes it
# (tested first, so a patch on other arguments fails).
t3_drain_patch() {
  local p=/spec/template/spec/containers/0/args
  case $1 in
    add) echo "[{\"op\": \"add\", \"path\": \"$p/-\", \"value\": \"-drain-window=$2\"}]" ;;
    remove) echo "[{\"op\": \"test\", \"path\": \"$p/1\", \"value\": \"-drain-window=$2\"}, {\"op\": \"remove\", \"path\": \"$p/1\"}]" ;;
    *) return 1 ;;
  esac
}

# t3_partition N: the gateway StatefulSet updates only pods gw-N and up.
t3_partition() {
  kubectl -n im patch statefulset gw -p "{\"spec\": {\"updateStrategy\": {\"type\": \"RollingUpdate\", \"rollingUpdate\": {\"partition\": $1}}}}" >/dev/null
}

# t3_proxy_scheduler NAME: kube-proxy's ConfigMap (JSON on stdin) with the
# IPVS scheduler set to NAME; fails unless config.conf has exactly one
# "  scheduler:" line.
t3_proxy_scheduler() {
  python3 -c '
import json, re, sys
cm = json.load(sys.stdin)
conf, n = re.subn(r"(?m)^  scheduler: *\S*$", "  scheduler: " + sys.argv[1], cm["data"]["config.conf"])
if n != 1:
    sys.exit("kube-proxy config.conf: %d scheduler lines, want 1" % n)
cm["data"]["config.conf"] = conf
print(json.dumps(cm))' "$1"
}

# t3_scheduler NAME NODE: kube-proxy on scheduler NAME: its ConfigMap, its
# pods restarted, then until NODE's /proc/net/ip_vs shows NAME on T3_LB's
# virtual service (kube-proxy edits a service whose scheduler differs),
# at most 90s. Prints that service (t3_ipvs).
t3_scheduler() {
  local f=$T2_OUT/kube-proxy-$1 i v=null
  kubectl -n kube-system get configmap kube-proxy -o json >"$f.old.json" || return 1
  t3_proxy_scheduler "$1" <"$f.old.json" >"$f.json" || return 1
  kubectl replace -f "$f.json" >/dev/null || return 1
  kubectl -n kube-system rollout restart daemonset/kube-proxy >/dev/null || return 1
  kubectl -n kube-system rollout status daemonset/kube-proxy --timeout=180s >/dev/null || return 1
  for i in $(seq 90); do
    docker exec "$2" cat /proc/net/ip_vs >"$f.ip_vs" 2>&1
    v=$(t3_ipvs "$f.ip_vs" "$T3_LB")
    [ "$(lg_py - 'd["scheduler"]' <<<"$v")" = "\"$1\"" ] && break
    sleep 1
  done
  echo "$v"
}

# t3_counters: a gateway's /metrics (stdin) as {"connections": {state: n},
# "admission_rejects_total": {reason: n}, "handshakes_total": {result: n}};
# null with none.
t3_counters() {
  python3 -c '
import json, re, sys
d = {}
for l in sys.stdin:
    m = re.match(r"goim_gateway_(connections|admission_rejects_total|handshakes_total)\{\w+=\"(\w+)\"\} (\S+)$", l.strip())
    if m:
        d.setdefault(m.group(1), {})[m.group(2)] = int(float(m.group(3)))
print(json.dumps(d or None))'
}

# t3_logic_kicks IP...: Kick first attempts over the Logic pods at IP...:
# {"first": all, "ok": succeeded, "dropped": dropped by a full queue,
# "timeout", "refused" (failed so)}; null if a pod does not answer.
t3_logic_kicks() {
  local ip body first=0 ok=0 dropped=0 timeout=0 refused=0 v w d x y
  for ip in "$@"; do
    body=$(t3_metrics "$ip") || { echo null; return; }
    v=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first"')
    w=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="ok"')
    d=$(stack_metric_in "$body" goim_logic_kick_dropped_total 'attempt="first"')
    x=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="timeout"')
    y=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="refused"')
    first=$((first + ${v/null/0})) ok=$((ok + ${w/null/0})) dropped=$((dropped + ${d/null/0}))
    timeout=$((timeout + ${x/null/0})) refused=$((refused + ${y/null/0}))
  done
  echo "{\"first\": $first, \"ok\": $ok, \"dropped\": $dropped, \"timeout\": $timeout, \"refused\": $refused}"
}

# ---- Node loss: the controller and the spare node (Plan 6d3a, #154) ----

# t3_nodeguard: the controller's state: {"pods": ["node ready restarts",
# ...], "listed" (its log has a first round: it can list nodes and
# pods), "held" (goim_nodeguard_held_nodes from its /metrics, null if
# not read), "errors" (its log's ERROR lines), "out_of_service" (the
# nodes with the node.kubernetes.io/out-of-service taint)}.
t3_nodeguard() {
  local pods log nodes held
  pods=$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{range .items[*]}{.spec.nodeName} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
  log=$(kubectl -n im logs deployment/nodeguard 2>&1)
  nodes=$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name} {.spec.taints[*].key}{"\n"}{end}')
  held=$(stack_metric_in "$(t3_metrics "$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{.items[0].status.podIP}')")" goim_nodeguard_held_nodes)
  python3 - "$pods" "$log" "$nodes" "$held" <<'PY'
import json, sys
pods, log, nodes, held = sys.argv[1:]
print(json.dumps({"pods": pods.splitlines(), "listed": "nodeguard: first round" in log, "held": json.loads(held),
                  "errors": [l for l in log.splitlines() if " ERROR " in l],
                  "out_of_service": [l.split()[0] for l in nodes.splitlines() if "node.kubernetes.io/out-of-service" in l]}))
PY
}

# t3_logic_spare_untaint: Logic may land on the spare Logic node.
t3_logic_spare_untaint() {
  local s
  s=$(kubectl get nodes -l goim.io/logic-spare -o jsonpath='{.items[*].metadata.name}') && [ -n "$s" ] || return 1
  kubectl taint node "$s" goim.io/logic-spare:NoSchedule- >/dev/null
}

# t3_spare: the spare node's name (empty without one).
t3_spare() { kubectl get nodes -l goim.io/spare -o jsonpath='{.items[*].metadata.name}'; }

# t3_spare_untaint: gateways may land on the spare node.
t3_spare_untaint() {
  local s
  s=$(t3_spare) && [ -n "$s" ] || return 1
  kubectl taint node "$s" goim.io/spare:NoSchedule- >/dev/null
}

# t3_spare_pin NODE: the spare node on NODE's CPU set (NODE is lost or
# drained, so its core is idle; #154.1).
t3_spare_pin() {
  local s c
  s=$(t3_spare) && [ -n "$s" ] && c=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$1") && [ -n "$c" ] || return 1
  docker update --cpuset-cpus "$c" "$s" >/dev/null
}

# ---- Node loss and drain: the scenarios (Plan 6d3b, #156) ----

# t3_setup CLIENTS: restart.sh's setup with the spare node (T3_SPARE=1),
# untainted once the six gateways are placed, then the cluster check
# (IPVS lc, 6 servers); a failed step or check stops the run. Sets
# T3_LOGIC_NODE and T3_LOGIC_IPS.
t3_setup() {
  local t=$SECONDS v cl
  T3_SPARE=1
  make redis-server >"$T2_OUT/redis-build.log" 2>&1 || t3_stop "make redis-server" "$T2_OUT/redis-build.log"
  t3_build >"$T2_OUT/build.log" 2>&1 || t3_stop "build" "$T2_OUT/build.log"
  t2_duration build $((SECONDS - t))
  t=$SECONDS
  t3_cluster_up >"$T2_OUT/cluster.log" 2>&1 || t3_stop "kind cluster" "$T2_OUT/cluster.log"
  t2_duration cluster $((SECONDS - t))
  t=$SECONDS
  t3_redis_up >"$T2_OUT/redis.log" 2>&1 || t3_stop "Redis Cluster" "$T2_OUT/redis.log"
  t3_deploy >"$T2_OUT/deploy.log" 2>&1 || t3_stop "deploy" "$T2_OUT/deploy.log"
  t2_duration deploy $((SECONDS - t))
  t3_spare_untaint >>"$T2_OUT/deploy.log" 2>&1 || t3_stop "spare untaint" "$T2_OUT/deploy.log"
  t3_probes >"$T2_OUT/probes.log" 2>&1 || t3_stop "probe pods" "$T2_OUT/probes.log"
  t3_sources $((($1 + 4999) / 5000)) >"$T2_OUT/sources.log" 2>&1 || t3_stop "goim-srcaddr" "$T2_OUT/sources.log"
  T3_LOGIC_NODE=$(kubectl get nodes -l 'goim.io/role=logic,!goim.io/logic-spare' -o jsonpath='{.items[0].metadata.name}')
  read -ra T3_LOGIC_IPS <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
  [ "${#T3_LOGIC_IPS[@]}" = 3 ] || t3_stop "Logic pods: ${#T3_LOGIC_IPS[@]}, want 3" "$T2_OUT/deploy.log"
  docker exec "$T3_LOGIC_NODE" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
  v=$(t3_ipvs "$T2_OUT/ip_vs-start.txt" "$T3_LB")
  cl=$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["servers"] == 6' <<<"$v")
  t2_check cluster "$cl" "\"service\": $v"
  [ "$cl" = true ] || exit 1
}

# t3_population CLIENTS RATE PREFIX: the SDK clients (loadgen main) and the
# online check; the run stops unless all log in. Sets T3_RAMP_T0 (unix s).
t3_population() {
  local rc
  [ "$2" -ge 1 ] 2>/dev/null || { echo "t3_population: RATE must be at least 1" >&2; exit 1; }
  T3_RAMP_T0=$(date +%s)
  lg_start main -mode sdk -clients "$1" -rate "$2" -uid-prefix "$3" -source-cidr "$T3_SOURCE_CIDR"
  lg_wait_online "$1" $(($1 / $2 + 180)); rc=$?
  t2_check online "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_get /stats '{k: d[k] for k in ("online", "logins", "failed", "lost", "backoff_clients", "login_latency")}')"
  [ "$rc" = 0 ] || exit 1
}

# t3_report_logs FILE...: the report's tail: the stopped step's log, each
# non-empty FILE, the pods' logs (last 30 lines each), the events.
t3_report_logs() {
  local f
  [ -n "${T3_STOP_LOG:-}" ] && { t2_section "stopped: $T3_STOP_WHAT failed, $(basename "$T3_STOP_LOG") (last 30 lines)"; tail -n 30 "$T3_STOP_LOG"; }
  for f in "$@" "$STACK_DIR"/logs/*.log "$STACK_DIR"/logs/k8s/*.log; do
    [ -s "$f" ] || continue
    t2_section "$(basename "$f") (last 30 lines)"
    tail -n 30 "$f"
  done
  [ -f "$STACK_DIR/logs/k8s/events.txt" ] && { t2_section "events (last 40)"; tail -n 40 "$STACK_DIR/logs/k8s/events.txt"; }
}

# t3_node_line NODE: "NODE|<Ready status>|<its lastTransitionTime>|<taint keys>".
t3_node_line() {
  kubectl get node "$1" -o jsonpath='NODE|{.status.conditions[?(@.type=="Ready")].status}|{.status.conditions[?(@.type=="Ready")].lastTransitionTime}|{.spec.taints[*].key}{"\n"}'
}

# t3_nodeloss ROUNDS POD LB PAUSE [UNPAUSE]: a node loss from rounds of
# "T <unix s>", t3_host_sample's POD lines and ip_vs (LB the client
# Service), t3_node_line's NODE line, and after the unpause
# "STALE|<gateway containers running on the node>". In seconds, null when
# not seen: unknown_s (PAUSE to the Ready condition's transition, read in
# the first round where it is not True), taint_s (that transition to the
# first round with the out-of-service taint), gone_s and ready_s (the
# transition to the first round without POD's first uid, and with a new
# uid Ready), lb_out_s (PAUSE to the first round where IPVS gives the old
# address no weight); after UNPAUSE: back_s (UNPAUSE to the transition back
# to True), untaint_s (that transition to the first round after it without
# the taint), stale_gone_s (UNPAUSE to the first STALE|0).
t3_nodeloss() {
  python3 - "$@" <<'PY'
import calendar, json, socket, struct, sys, time
path, pod, lb, pause = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
unpause = int(sys.argv[5]) if len(sys.argv) > 5 else None
ip, port = lb.rsplit(":", 1)
want = "%08X:%04X" % (struct.unpack("!I", socket.inet_aton(ip))[0], int(port))
def ts(s):
    try:
        return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))
    except ValueError:
        return None
rounds, cur, insvc = [], None, False
for line in open(path):
    w, f = line.split(), line.rstrip("\n").split("|")
    if len(w) == 2 and w[0] == "T":
        cur, insvc = {"t": int(w[1]), "pods": False, "pod": None, "node": None, "stale": None, "ipvs": None}, False
        rounds.append(cur)
    elif cur is None or not w:
        continue
    elif f[0] == "POD" and len(f) >= 6:
        cur["pods"] = True
        if f[1] == pod:
            cur["pod"] = {"uid": f[2], "ip": f[3], "ready": f[4] == "true"}
    elif f[0] == "NODE" and len(f) >= 4:
        cur["node"] = {"ready": f[1], "ltt": ts(f[2]), "oos": "node.kubernetes.io/out-of-service" in f[3].split()}
    elif f[0] == "STALE" and len(f) == 2 and f[1].isdigit():
        cur["stale"] = int(f[1])
    elif w[0] in ("TCP", "UDP"):
        insvc = w[:2] == ["TCP", want]
        if insvc:
            cur["ipvs"] = {}
    elif insvc and w[0] == "->" and len(w) >= 6:
        cur["ipvs"][socket.inet_ntoa(struct.pack("!I", int(w[1].split(":")[0], 16)))] = int(w[3])
def first(ok, t0=0):
    return next((r for r in rounds if r["t"] >= t0 and ok(r)), None)
def sub(a, b):
    return None if a is None or b is None else a - b
old = next((r["pod"] for r in rounds if r["pod"]), {"uid": None, "ip": None})
r = first(lambda r: r["node"] and r["node"]["ready"] != "True")
lost = r["node"]["ltt"] if r else None
at = lambda r: r["t"] if r else None
out = {"unknown_s": sub(lost, pause),
       "taint_s": sub(at(first(lambda r: r["node"] and r["node"]["oos"])), lost),
       "gone_s": sub(at(first(lambda r: r["pods"] and (r["pod"] is None or r["pod"]["uid"] != old["uid"]))), lost),
       "ready_s": sub(at(first(lambda r: r["pod"] and r["pod"]["uid"] != old["uid"] and r["pod"]["ready"])), lost),
       "lb_out_s": sub(at(first(lambda r: r["ipvs"] is not None and r["ipvs"].get(old["ip"], 0) == 0)), pause),
       "back_s": None, "untaint_s": None, "stale_gone_s": None}
if unpause is not None:
    r = first(lambda r: r["node"] and r["node"]["ready"] == "True", unpause)
    back = r["node"]["ltt"] if r else None
    out["back_s"] = sub(back, unpause)
    if back is not None:
        out["untaint_s"] = sub(at(first(lambda r: r["node"] and not r["node"]["oos"], max(back, unpause))), back)
    out["stale_gone_s"] = sub(at(first(lambda r: r["stale"] == 0, unpause)), unpause)
print(json.dumps(out))
PY
}

# t3_buckets METRIC: METRIC's histogram buckets over the scrapes on stdin,
# summed (stack_buckets' JSON); null without any.
t3_buckets() {
  awk -v m="$1_bucket" '
    index($1, m "{") == 1 && match($1, /le="[^"]*"/) {
      le = substr($1, RSTART + 4, RLENGTH - 5)
      if (!(le in s)) order[++n] = le
      s[le] += $NF }
    END { if (!n) { print "null"; exit }
          out = ""
          for (i = 1; i <= n; i++) out = out (i > 1 ? ", " : "") "\"" order[i] "\": " sprintf("%.0f", s[order[i]])
          print "{" out "}" }'
}

# t3_login_buckets POD...: the gateways' Login histograms summed
# (t3_buckets); null if one does not answer.
t3_login_buckets() {
  local p b=""
  for p in "$@"; do b+="$(t3_metrics "$p.gateway.im.svc.cluster.local")"$'\n' || { echo null; return; }; done
  t3_buckets goim_gateway_login_seconds <<<"$b"
}

# t3_goroutines FILE: lines "IP N" (a Logic pod's go_goroutines) as
# {"first": {IP: N}, "max": {IP: N}, "growth" (the most a pod grew over its
# first sample), "growth_by": {IP: N}, "samples"}; a line without a number
# is skipped.
t3_goroutines() {
  python3 - "$1" <<'PY'
import json, sys
first, top, n = {}, {}, 0
for l in open(sys.argv[1]):
    f = l.split()
    if len(f) != 2:
        continue
    try:
        v = int(float(f[1]))  # a value written as a float (1.5e+02) counts
    except ValueError:
        continue
    first.setdefault(f[0], v)
    top[f[0]] = max(top.get(f[0], 0), v)
    n += 1
by = {k: top[k] - first[k] for k in top}
print(json.dumps({"first": first, "max": top, "growth": max(by.values() or [None]), "growth_by": by, "samples": n}))
PY
}

# t3_kick_targets IP...: the Kick targets of each Logic pod, the distinct
# target labels of goim_logic_kick_queue_depth, as {"IP": N}; N is null if
# the pod does not answer.
t3_kick_targets() {
  local ip body n out=""
  for ip in "$@"; do
    if body=$(t3_metrics "$ip"); then
      n=$(awk '/^goim_logic_kick_queue_depth\{/ { if (match($0, /target="[^"]*"/)) t[substr($0, RSTART, RLENGTH)] = 1 } END { n = 0; for (k in t) n++; print n }' <<<"$body")
    else n=null; fi
    out+="${out:+, }\"$ip\": $n"
  done
  echo "{$out}"
}

# t3_kick_targets_merge OLD NEW: t3_kick_targets' readings merged per pod:
# OLD's value where it is not null, else NEW's. A re-read fills the pods
# still unanswered and never drops an answer (98 final review). OLD may be
# null.
t3_kick_targets_merge() {
  python3 -c 'import json, sys
o, n = json.loads(sys.argv[1]) or {}, json.loads(sys.argv[2])
print(json.dumps({k: o.get(k) if o.get(k) is not None else v for k, v in n.items()}))' "$1" "$2"
}

# t3_available ROUNDS: rounds of "T <unix s>" and POD lines (t3_host_sample's
# format), maybe "PDB|<currentHealthy>|<disruptionsAllowed>": {"rounds" (with
# a POD line), "min" (the fewest pods Ready and not deleting in one), "at"
# (its time), "uids" (distinct), "deleting" (rounds with a deleting pod),
# "allowed" ([min, max] disruptionsAllowed, null without PDB lines)}.
t3_available() {
  python3 - "$1" <<'PY'
import json, sys
rounds, cur, uids, allowed = [], None, set(), []
for l in open(sys.argv[1]):
    f = l.rstrip("\n").split("|")
    if l.startswith("T "):
        cur = {"t": int(l.split()[1]), "up": 0, "pods": 0, "del": False}
        rounds.append(cur)
    elif cur is None:
        continue
    elif f[0] == "POD" and len(f) >= 6:
        uids.add(f[2])
        cur["pods"] += 1
        cur["up"] += f[4] == "true" and f[5] == ""
        cur["del"] = cur["del"] or f[5] != ""
    elif f[0] == "PDB" and len(f) == 3 and f[2].isdigit():
        allowed.append(int(f[2]))
seen = [r for r in rounds if r["pods"]]
low = min(seen, key=lambda r: r["up"]) if seen else None
print(json.dumps({"rounds": len(seen), "min": low["up"] if low else None, "at": low["t"] if low else None, "uids": len(uids),
                  "deleting": sum(r["del"] for r in seen), "allowed": [min(allowed), max(allowed)] if allowed else None}))
PY
}
