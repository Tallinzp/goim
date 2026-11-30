#!/usr/bin/env bash
# Tests for scripts/tier3/lib.sh that run on any machine (make
# test-scripts, Plan 6d1): the guard's Tier 3 refusals, the scale, the run
# overlay rendered by the pinned kubectl, kind.yaml decoded by the pinned
# kind, and the readers. Needs python3 and make k8s-tools.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fails=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fails=$((fails + 1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got [$2], want [$3]"; fi; }
contains() { case "$2" in *"$3"*) ok "$1" ;; *) bad "$1: [$2] lacks [$3]" ;; esac; }
get() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(eval(sys.argv[2]))' "$1" "$2"; }
K8S=$PWD/.cache/k8s/bin
[ -x "$K8S/kubectl" ] && [ -x "$K8S/kind" ] || { echo "tier3 lib_test: run make k8s-tools first" >&2; exit 2; }
. scripts/tier2/lib.sh
. scripts/stack.sh
. scripts/loadgen.sh
. scripts/tier3/lib.sh

# The guard: GOIM_TEST_TIER=3 and TARGET, before anything else runs.
run_init() { (cd "$tmp/repo" && env "$@" bash -c ". '$OLDPWD/scripts/tier2/lib.sh'; . '$OLDPWD/scripts/tier3/lib.sh'; T2_MIN_CORES=1 T2_MIN_MEM_GB=1; t3_init x; echo reached" 2>&1); }
mkdir -p "$tmp/repo" && git -C "$tmp/repo" init -q
out=$(run_init GOIM_TEST_TIER=2 TARGET=local); expect "init: GOIM_TEST_TIER=2 is refused" "$?" 2
contains "init: names Tier 3" "$out" "GOIM_TEST_TIER=3"
out=$(run_init GOIM_TEST_TIER=3 TARGET=); expect "init: no TARGET is refused" "$?" 2
contains "init: names TARGET" "$out" "TARGET=local"
out=$(run_init GOIM_TEST_TIER=3 TARGET=cloud); expect "init: TARGET=cloud is refused" "$?" 2
contains "init: cloud does not exist yet" "$out" "cloud cluster"
out=$(run_init GOIM_TEST_TIER=3 TARGET=local TIER3_SCALE=2); expect "init: scale 2 is refused" "$?" 2
# The sudoers line for goim-srcaddr: a sudo that refuses -l makes the guard refuse.
mkdir -p "$tmp/nosudo" && for t in docker curl python3; do printf '#!/bin/sh\nexit 0\n' >"$tmp/nosudo/$t"; done
printf '#!/bin/sh\nexit 1\n' >"$tmp/nosudo/sudo" && chmod +x "$tmp/nosudo"/*
out=$(run_init GOIM_TEST_TIER=3 TARGET=local PATH="$tmp/nosudo:$PATH"); expect "init: no sudoers line for goim-srcaddr is refused" "$?" 2
contains "init: points to host-setup" "$out" "sudo scripts/tier2/host-setup.sh"
r=$(ls "$tmp/repo/tier3-results"/x-*/result.json 2>/dev/null | head -n 1)
expect "init: a refused run's result.json says tier 3" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["tier"])' "$r" 2>&1)" 3

# The scale (spec: TIER3_SCALE, the per-gateway cap 250k x scale).
expect "cap: the default scale" "$(t3_cap 0.15)" 37500
expect "cap: scale 1" "$(t3_cap 1)" 250000
for s in 0 1.5 -0.1 abc ""; do t3_cap "$s" >/dev/null; expect "cap: '$s' is refused" "$?" 1; done

# The run overlay, rendered with the pinned kubectl: the local overlay with
# the run's values, every name reference rewritten to the hashed names.
mkdir -p "$tmp/k8s/keys" && echo '{"keys": []}' >"$tmp/k8s/keys/jwks.json"
t3_overlay "$tmp/k8s" 172.18.0.1:17020,172.18.0.1:17021 37500
"$K8S/kubectl" kustomize "$tmp/k8s" >"$tmp/rendered.yaml" 2>"$tmp/render.err"; expect "overlay: renders" "$?" 0
r=$(python3 - "$tmp/rendered.yaml" <<'PY'
import json, re, sys
docs = open(sys.argv[1]).read().split("\n---\n")
def has(kind, name, *subs):
    return any(f"kind: {kind}\n" in d and re.search(rf"^  name: {name}$", d, re.M) and all(s in d for s in subs) for d in docs)
cm = re.search(r"name: (goim-config-\w+)", open(sys.argv[1]).read()).group(1)
print(json.dumps({
  "config": has("ConfigMap", cm, "MAX_CONNS: \"37500\"", "REDIS_ADDRS: 172.18.0.1:17020,172.18.0.1:17021", "JWKS_URL: \"\""),
  "gw": has("StatefulSet", "gw", f"name: {cm}", "image: goim:tier3", "imagePullPolicy: Never", "goim.io/role: gateway", "secretName: noise-keys"),
  "logic": has("Deployment", "logic", f"name: {cm}", "name: jwks-fallback-", "goim.io/role: logic"),
  "client": has("Service", "gateway-client", "type: NodePort", "nodePort: 30800"),
  "guard": has("Deployment", "nodeguard", "image: goim:tier3", "imagePullPolicy: Never", "serviceAccountName: nodeguard",
               "node-role.kubernetes.io/control-plane: \"\"", "key: node-role.kubernetes.io/control-plane"),
  "ns": all("namespace: im" in d for d in docs if not re.search(r"^kind: (Namespace|ClusterRole)$", d, re.M))}))
PY
)
expect "overlay: config, gateways, Logic, client NodePort, nodeguard, namespace" "$r" \
  '{"config": true, "gw": true, "logic": true, "client": true, "guard": true, "ns": true}'

# kind.yaml decodes strictly (kind refuses an unknown field before it
# needs docker): with a docker that fails, the error is docker's.
mkdir -p "$tmp/bin" && printf '#!/bin/sh\nexit 1\n' >"$tmp/bin/docker" && chmod +x "$tmp/bin/docker"
out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config scripts/tier3/kind.yaml 2>&1)
contains "kind.yaml: decodes, kind goes on to docker" "$out" "docker info"
sed 's/    labels:/    labelz:/' scripts/tier3/kind.yaml >"$tmp/bad.yaml"
out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config "$tmp/bad.yaml" 2>&1)
contains "kind.yaml: a typo is refused" "$out" "field labelz not found"

# Every scenario line that counts the Logic pods wants the base's replicas
# (Plan 6d4: 3); the smoke's ready check, t3_setup and restart.sh.
r=$(awk '/^  replicas:/ { print $2; exit }' deploy/k8s/base/logic.yaml)
c=$(for f in smoke lib restart; do
  grep -o -E 'wc -l\)" = [0-9]+ \] && echo true|#\{?(T3_LOGIC_IPS|logic_ips)\[@\]\}" = [0-9]+' scripts/tier3/$f.sh | grep -o -E '[0-9]+' | tail -n 1
done | paste -sd, -)
expect "Logic pod counts in the scenarios = the base's replicas" "$c" "$r,$r,$r"

# t3_kind_config: kind.yaml as it is, or with the spare node last.
t3_kind_config "$tmp/kind0.yaml"; expect "kind config: no spare is kind.yaml" "$(cmp "$tmp/kind0.yaml" scripts/tier3/kind.yaml && echo same)" same
T3_SPARE=1 t3_kind_config "$tmp/kind1.yaml"
out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config "$tmp/kind1.yaml" 2>&1)
contains "kind config: the spare decodes, kind goes on to docker" "$out" "docker info"
r=$(python3 - "$tmp/kind1.yaml" <<'PY'
import sys, yaml
n = yaml.safe_load(open(sys.argv[1]))["nodes"]
s = n[-1]
taints = yaml.safe_load(s["kubeadmConfigPatches"][0])["nodeRegistration"]["taints"]
print(len(n), [x.get("labels", {}).get("goim.io/role") for x in n].count("gateway"), s["labels"], [(t["key"], t["effect"]) for t in taints])
PY
)
expect "kind config: 9 nodes, the 7th gateway node last, both taints" "$r" \
  "9 7 {'goim.io/role': 'gateway', 'goim.io/spare': 'true'} [('goim.io/role', 'NoSchedule'), ('goim.io/spare', 'NoSchedule')]"
T3_SPARE=1 T3_LOGIC_SPARE=1 t3_kind_config "$tmp/kind2.yaml"
out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config "$tmp/kind2.yaml" 2>&1)
contains "kind config: both spares decode, kind goes on to docker" "$out" "docker info"
r=$(python3 - "$tmp/kind2.yaml" <<'PY'
import sys, yaml
n = yaml.safe_load(open(sys.argv[1]))["nodes"]
s = n[-1]
taints = yaml.safe_load(s["kubeadmConfigPatches"][0])["nodeRegistration"]["taints"]
print(len(n), n[-2]["labels"].get("goim.io/spare"), s["labels"], [(t["key"], t["effect"]) for t in taints])
PY
)
expect "kind config: 10 nodes, the spare Logic node after the spare, its taint" "$r" \
  "10 true {'goim.io/role': 'logic', 'goim.io/logic-spare': 'true'} [('goim.io/logic-spare', 'NoSchedule')]"

# t3_balance: within 10% of the mean (#150.3).
b=$(t3_balance gw-0=1000 gw-1=1050 gw-2=950 gw-3=1000 gw-4=1000 gw-5=1000)
expect "balance: 5% passes" "$(get "$b" '(d["total"], d["max_dev_pct"], d["ok"])')" "(6000, 5.0, True)"
b=$(t3_balance gw-0=1200 gw-1=960 gw-2=960 gw-3=960 gw-4=960 gw-5=960)
expect "balance: 20% fails" "$(get "$b" '(d["max_dev_pct"], d["ok"])')" "(20.0, False)"
expect "balance: zero connections fail" "$(get "$(t3_balance gw-0=0 gw-1=0)" 'd["ok"]')" False
expect "balance: no counts" "$(t3_balance)" null
expect "balance: an unreadable count" "$(t3_balance gw-0=1000 gw-1=null)" null

# t3_ipvs: the NodePort's virtual service on the node's own address.
cat >"$tmp/ip_vs" <<'IPVS'
IP Virtual Server version 1.2.1 (size=4096)
Prot LocalAddress:Port Scheduler Flags
  -> RemoteAddress:Port Forward Weight ActiveConn InActConn
TCP  0A600001:01BB lc
  -> AC120005:192B                Masq    1      0          0
TCP  AC120009:7850 lc
  -> 0AF40101:1F40                Masq    1      1001       0
  -> 0AF40201:1F40                Masq    1      999        2
TCP  0AF40001:7850 rr
  -> 0AF40101:1F40                Masq    1      0          0
IPVS
expect "ipvs: the service on the node's address" "$(t3_ipvs "$tmp/ip_vs" 172.18.0.9:30800)" \
  '{"scheduler": "lc", "servers": 2, "live": 2, "active": [1001, 999]}'
# A terminated endpoint IPVS still holds (weight 0, closed connections left).
sed -i 's/^\(  -> 0AF40201:1F40 .*\)$/\1\n  -> 0AF40301:1F40                Masq    0      0          2558/' "$tmp/ip_vs"
expect "ipvs: a weight-0 server is not live" "$(t3_ipvs "$tmp/ip_vs" 172.18.0.9:30800)" \
  '{"scheduler": "lc", "servers": 3, "live": 2, "active": [1001, 999, 0]}'
expect "ipvs: no such service" "$(t3_ipvs "$tmp/ip_vs" 172.18.0.8:30800)" null

# t3_steps (Plan 6d2): gw-1 restarted in one step beside gw-0. Host rounds
# t=100..116: gw-1's old uid deleting from 102, gone after 110, the new one
# Ready at 113; IPVS gives the old address weight 1 until 102, then 0, but
# 1 again at 108 in the late case. Metrics: the old process (start 1000)
# rejects 2 draining connections at 103 and 1 more at 109 (late, past
# 102 + 5), closes 3 Kicked; the new one (start 2000) fills from 0 to 40;
# gw-0 holds 100 and refuses 4 no_slot in the step.
steps_fixture() { # LATE_IPVS
  local t ip=0A000002 h=$tmp/host.txt m=$tmp/met.txt
  : >"$h"; : >"$m"
  for t in $(seq 100 116); do
    echo "T $t" >>"$h"
    echo "POD|gw-0|u0|10.0.0.1|true|" >>"$h"
    if [ "$t" -le 110 ]; then
      echo "POD|gw-1|u1|10.0.0.2|$([ "$t" -lt 102 ] && echo true || echo false)|$([ "$t" -ge 102 ] && echo 2026-11-28T00:00:00Z)" >>"$h"
    elif [ "$t" -ge 112 ]; then
      echo "POD|gw-1|u1b|10.0.0.3|$([ "$t" -ge 113 ] && echo true || echo false)|" >>"$h"
    fi
    printf 'IP Virtual Server version 1.2.1 (size=4096)\nProt LocalAddress:Port Scheduler Flags\n  -> RemoteAddress:Port Forward Weight ActiveConn InActConn\nTCP  AC120009:7850 lc\n  -> 0A000001:1F40 Masq 1 100 0\n' >>"$h"
    if [ "$t" -le 110 ]; then
      w=0; { [ "$t" -lt 102 ] || { [ "$1" = 1 ] && [ "$t" = 108 ]; }; } && w=1
      echo "  -> $ip:1F40 Masq $w 50 0" >>"$h"
    fi
    echo "T $t" >>"$m"
    echo "gw-0 process_start_time_seconds 500" >>"$m"
    echo "gw-0 goim_gateway_connections{state=\"online\"} 100" >>"$m"
    echo "gw-0 goim_gateway_handshakes_total{result=\"no_slot\"} $([ "$t" -ge 105 ] && echo 4 || echo 0)" >>"$m"
    if [ "$t" -le 110 ]; then
      echo "gw-1 process_start_time_seconds 1000" >>"$m"
      echo "gw-1 goim_gateway_connections{state=\"online\"} $([ "$t" -lt 102 ] && echo 50 || echo $((50 - (t - 102) * 5)))" >>"$m"
      echo "gw-1 goim_gateway_connections{state=\"handshake\"} 7" >>"$m"
      echo "gw-1 goim_gateway_admission_rejects_total{reason=\"draining\"} $(((t >= 103) * 2 + (t >= 109)))" >>"$m"
      echo "gw-1 goim_gateway_kicks_total{result=\"closed\"} $([ "$t" -ge 104 ] && echo 3 || echo 0)" >>"$m"
    elif [ "$t" -ge 112 ]; then
      echo "gw-1 process_start_time_seconds 2000" >>"$m"
      echo "gw-1 goim_gateway_connections{state=\"online\"} $(((t - 112) * 10 < 40 ? (t - 112) * 10 : 40))" >>"$m"
    fi
  done
}
steps_fixture 0
s=$(t3_steps "$tmp/host.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
expect "steps: one step, its times" "$(get "$s" '[(x["pod"], x["t_s"], x["drain_s"], x["ready_s"], x["lb_out_s"]) for x in d["steps"]]')" "[('gw-1', 2, 8, 11, 0)]"
expect "steps: the old address's weight before the deletion" "$(get "$s" '[x["lb_before"] for x in d["steps"]]')" "[1]"
expect "steps: the drain's samples, the late draining reject, no late IPVS weight" "$(get "$s" '[(x["drain_samples"], x["late_rejects"], x["late_ipvs"], x["kicks_closed"]) for x in d["steps"]]')" "[(9, 1, 0, 3)]"
expect "steps: late samples (after the settle), recorded" "$(get "$s" 'd["steps"][0]["late_samples"]')" 4
# A last sample that lacks a counter's line does not lower the delta.
awk '/^T /{t=$2} !(t==110 && /^gw-1 goim_gateway_(kicks_total|admission_rejects_total)/)' "$tmp/met.txt" >"$tmp/met-gap.txt"
s2=$(t3_steps "$tmp/host.txt" "$tmp/met-gap.txt" 172.18.0.9:30800 5)
expect "steps: a missing line in the last sample is not a zero" "$(get "$s2" '(d["steps"][0]["late_rejects"], d["steps"][0]["kicks_closed"])')" "(1, 3)"
expect "steps: counts at the start and the end" "$(get "$s" '(d["steps"][0]["counts_start"], d["steps"][0]["counts_end"])')" "({'gw-0': 100, 'gw-1': 50}, {'gw-0': 100, 'gw-1': 40})"
expect "steps: refusals by pod" "$(get "$s" 'd["steps"][0]["refused"]')" "{'gw-0': {'no_slot': 4}}"
expect "steps: max open and end counts" "$(get "$s" '(d["max_open"], d["end_counts"])')" "({'gw-0': 100, 'gw-1': 57}, {'gw-0': 100, 'gw-1': 40})"
steps_fixture 1
s=$(t3_steps "$tmp/host.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
expect "steps: weight back after the settle is late" "$(get "$s" 'd["steps"][0]["late_ipvs"]')" 1
# The fresh pod: the fewest online at the start, gw-0 (100) when gw-1 is the step.
expect "steps: the fresh pod" "$(get "$s" 'd["steps"][0]["fresh"]')" "{'pod': 'gw-0', 'start': 100, 'end': 100, 'peak_rate': 0.0, 'fill_s': 0}"
# A round whose ip_vs has no service for the address (a failed read) is no
# evidence: all rounds without it, lb_out_s is null; rounds 102-103 without
# it (weight is 0 there), lb_out_s is 2 (round 104), not 0.
steps_fixture 0
sed -i '/^TCP  AC120009:7850/,/^  -> 0A000001:1F40/d' "$tmp/host.txt"
s=$(t3_steps "$tmp/host.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
expect "steps: no round has the service, lb_out_s null" "$(get "$s" '(d["steps"][0]["lb_out_s"], d["steps"][0]["late_ipvs"])')" "(None, 0)"
steps_fixture 0
awk '/^T /{t=$2} !(t>=102 && t<=103 && (/^TCP/ || /^  ->/))' "$tmp/host.txt" >"$tmp/host2.txt"
s=$(t3_steps "$tmp/host2.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
expect "steps: rounds without the service are skipped, not weight 0" "$(get "$s" 'd["steps"][0]["lb_out_s"]')" 2
expect "steps: no rounds" "$(: >"$tmp/empty"; t3_steps "$tmp/empty" "$tmp/empty" 172.18.0.9:30800 5)" \
  '{"steps": [], "max_open": {}, "end_counts": {}}'

# T3_SAMPLER under sh with a fake wget: only the counters it reads, each
# prefixed with its pod; a T line per round.
mkdir -p "$tmp/wget" && cat >"$tmp/wget/wget" <<'W'
#!/bin/sh
case "$*" in *gw-3.*) exit 1 ;; esac
printf '# HELP x\ngoim_gateway_connections{state="online"} 5\ngoim_gateway_login_seconds_bucket{le="1"} 2\nprocess_start_time_seconds 1.7e+09\ngoim_gateway_ready 1\n'
W
chmod +x "$tmp/wget/wget"
out=$(PATH=$tmp/wget:$PATH sh -c "$T3_SAMPLER" 2)
r=$(grep -c '^T ' <<<"$out")
expect "sampler: 1 or 2 rounds, 5 pods x 3 lines each (gw-3 does not answer)" "$([ "$r" -ge 1 ] && echo "$((r * 15))" || echo none)" "$(grep -c '^gw-' <<<"$out")"
expect "sampler: lines as read" "$(grep '^gw-0 ' <<<"$out" | sort -u | paste -sd';' -)" \
  'gw-0 goim_gateway_connections{state="online"} 5;gw-0 goim_gateway_ready 1;gw-0 process_start_time_seconds 1.7e+09'

# No pod's lines are split by another's: every round's pods come in blocks.
printf '#!/bin/sh\nprintf "process_start_time_seconds 1\\n"; sleep 0.2; printf "goim_gateway_ready 1\\n"\n' >"$tmp/wget/wget"
out=$(PATH=$tmp/wget:$PATH sh -c "$T3_SAMPLER" 1)
expect "sampler: a pod's lines stay together" "$(awk '/^T / { p = ""; delete seen } /^gw-/ { if ($1 != p && seen[$1]++) bad++; p = $1 } END { print bad + 0 }' <<<"$out")" 0

# t3_sample_wait: until all 6 pods have a process start line.
for k in 0 1 2 3 4; do echo "gw-$k process_start_time_seconds 1000"; done >"$tmp/sw.txt"
out=$(t3_sample_wait "$tmp/sw.txt" 2); expect "sample wait: 5 pods, fails" "$?" 1
echo "gw-4 process_start_time_seconds 1001" >>"$tmp/sw.txt"
out=$(t3_sample_wait "$tmp/sw.txt" 2); expect "sample wait: gw-5 missing (gw-4 twice), fails" "$?" 1
(sleep 1; echo "gw-5 process_start_time_seconds 1000" >>"$tmp/sw.txt") &
out=$(t3_sample_wait "$tmp/sw.txt" 5); expect "sample wait: the sixth pod shows up" "$?" 0
out=$(t3_sample_wait "$tmp/none.txt" 1); expect "sample wait: no file, fails" "$?" 1

# t3_counters, t3_conntrack.
expect "counters: by kind" "$(printf 'goim_gateway_connections{state="online"} 12\ngoim_gateway_admission_rejects_total{reason="draining"} 3\ngoim_gateway_handshakes_total{result="no_slot"} 1e+03\ngoim_gateway_ready 1\n' | t3_counters)" \
  '{"connections": {"online": 12}, "admission_rejects_total": {"draining": 3}, "handshakes_total": {"no_slot": 1000}}'
expect "counters: none" "$(echo x | t3_counters)" null
printf 'cpu=0   \tfound=2 invalid=1 insert=0 insert_failed=0 drop=3 early_drop=0 error=0 search_restart=0 clash_resolve=1 chaintoolong=0 \ncpu=1   \tfound=16 invalid=0 insert=0 insert_failed=1 drop=0 early_drop=0 error=0 search_restart=2 clash_resolve=0 chaintoolong=0 \nentries=40960\n' >"$tmp/ct"
expect "conntrack: conntrack -S summed over CPUs, entries once" "$(t3_conntrack "$tmp/ct")" \
  '{"entries": 40960, "found": 18, "invalid": 1, "insert": 0, "insert_failed": 1, "drop": 3, "early_drop": 0, "error": 0, "search_restart": 2, "clash_resolve": 1, "chaintoolong": 0}'
printf 'cpu=0 found=2\n' >"$tmp/ct"; expect "conntrack: no entries line" "$(t3_conntrack "$tmp/ct")" null
echo garbage >"$tmp/ct"; expect "conntrack: unreadable" "$(t3_conntrack "$tmp/ct")" null

# t3_drain_patch on the rendered StatefulSet, applied by the pinned kubectl.
python3 -c 'import sys; print(next(d for d in open(sys.argv[1]).read().split("\n---\n") if "kind: StatefulSet" in d))' "$tmp/rendered.yaml" >"$tmp/sts.yaml"
args() { "$K8S/kubectl" patch --local -f "$1" --type=json -p "$2" -o json 2>&1 >"$3"; }
argv() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["spec"]["template"]["spec"]["containers"][0]["args"])' "$1" 2>&1; }
args "$tmp/sts.yaml" "$(t3_drain_patch add 5s)" "$tmp/sts5.json"
expect "drain patch: added" "$(argv "$tmp/sts5.json")" "['-max-conns=\$(MAX_CONNS)', '-drain-window=5s']"
args "$tmp/sts5.json" "$(t3_drain_patch remove 5s)" "$tmp/sts0.json"
expect "drain patch: removed" "$(argv "$tmp/sts0.json")" "['-max-conns=\$(MAX_CONNS)']"
out=$(args "$tmp/sts5.json" "$(t3_drain_patch remove 9s)" "$tmp/stsx.json"); contains "drain patch: removing another window fails" "$out" "test"

# t3_proxy_scheduler: kubeadm's kube-proxy ConfigMap, the ipvs scheduler only.
cat >"$tmp/cm.json" <<'CM'
{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "kube-proxy", "namespace": "kube-system"},
 "data": {"config.conf": "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nipvs:\n  excludeCIDRs: null\n  scheduler: lc\n  strictARP: false\nmode: ipvs\n", "kubeconfig.conf": "x"}}
CM
expect "proxy scheduler: lc to wlc" "$(t3_proxy_scheduler wlc <"$tmp/cm.json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["config.conf"])' | grep scheduler)" "  scheduler: wlc"
sed 's/  scheduler: lc\\n//' "$tmp/cm.json" | t3_proxy_scheduler wlc >/dev/null 2>&1; expect "proxy scheduler: no scheduler line fails" "$?" 1

# t3_scheduler with a fake kubectl (get prints the ConfigMap, replace keeps
# the file) and docker (an ip_vs with wlc): the ConfigMap sent, then IPVS.
mkdir -p "$tmp/sched"
cat >"$tmp/sched/kubectl" <<K
#!/bin/sh
echo "\$*" >>"$tmp/sched/calls"
case "\$*" in *"get configmap"*) cat "$tmp/cm.json" ;; replace*) cp "\$3" "$tmp/sched/replaced" ;; esac
K
printf '#!/bin/sh\nprintf "TCP  AC120009:7850 wlc\\n  -> 0A000001:1F40 Masq 1 0 0\\n"\n' >"$tmp/sched/docker"
chmod +x "$tmp/sched"/*
out=$(PATH=$tmp/sched:$PATH T2_OUT=$tmp T3_LB=172.18.0.9:30800 t3_scheduler wlc node)
expect "scheduler: the service on wlc" "$out" '{"scheduler": "wlc", "servers": 1, "live": 1, "active": [0]}'
contains "scheduler: the ConfigMap replaced with wlc" "$(cat "$tmp/sched/replaced")" 'scheduler: wlc'
contains "scheduler: kube-proxy restarted" "$(cat "$tmp/sched/calls")" "rollout restart daemonset/kube-proxy"

# t3_logic_kicks over two Logic pods (t3_metrics replaced).
t3_metrics() { case $1 in a) printf 'goim_logic_kick_attempts_total{attempt="first",result="ok"} 7\ngoim_logic_kick_attempts_total{attempt="first",result="refused"} 2\ngoim_logic_kick_attempts_total{attempt="retry",result="ok"} 5\n' ;; b) printf 'goim_logic_kick_dropped_total{attempt="first",target_lease="l1"} 1\ngoim_logic_kick_dropped_total{attempt="retry",target_lease="l1"} 4\ngoim_logic_kick_attempts_total{attempt="first",result="timeout"} 3\ngoim_logic_kick_attempts_total{attempt="retry",result="timeout"} 6\n' ;;
  gw-[0-9].gateway.im.svc.cluster.local) printf 'goim_gateway_login_seconds_bucket{le="0.005"} 3\ngoim_gateway_login_seconds_bucket{le="+Inf"} 10\n' ;; *) return 1 ;; esac; }
expect "logic kicks: summed, a pod with none is 0" "$(t3_logic_kicks a b)" '{"first": 12, "ok": 7, "dropped": 1, "timeout": 3, "refused": 2}'
expect "logic kicks: a pod that does not answer" "$(t3_logic_kicks a c)" null
# t3_login_buckets: the gateways' Login histograms summed (Plan 6d3b).
expect "login buckets: two gateways summed" "$(t3_login_buckets gw-1 gw-2)" '{"0.005": 6, "+Inf": 20}'
expect "login buckets: a gateway that does not answer" "$(t3_login_buckets gw-1 gw-x)" null
. scripts/tier3/lib.sh # t3_metrics back

# t3_nodeguard with a fake kubectl: its pod, its log, the nodes' taints.
mkdir -p "$tmp/guard"
cat >"$tmp/guard/kubectl" <<'K'
#!/bin/sh
case "$*" in
  *"app=nodeguard -o jsonpath={.items[0].status.podIP}"*) echo 10.244.0.9 ;;
  *"get pods -l app=nodeguard"*) echo "goim-t3-control-plane true 0" ;;
  *logs*) [ -n "${NOLOG:-}" ] || printf '2026/11/28 12:00:00 INFO nodeguard: start threshold=2m0s\n2026/11/28 12:00:00 INFO nodeguard: first round nodes=8 gateway_pods=6\n2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x\n' ;;
  *"get nodes"*) printf 'goim-t3-control-plane node-role.kubernetes.io/control-plane\ngoim-t3-worker goim.io/role node.kubernetes.io/out-of-service\ngoim-t3-worker7 \n' ;;
esac
K
chmod +x "$tmp/guard/kubectl"
t3_metrics() { [ "$1" = 10.244.0.9 ] && [ -z "${NOMETRICS:-}" ] && printf '# TYPE goim_nodeguard_held_nodes gauge\ngoim_nodeguard_held_nodes 4\n'; }
expect "nodeguard: pods, first round, held, errors, tainted nodes" "$(PATH=$tmp/guard:$PATH t3_nodeguard)" \
  '{"pods": ["goim-t3-control-plane true 0"], "listed": true, "held": 4, "errors": ["2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x"], "out_of_service": ["goim-t3-worker"]}'
expect "nodeguard: no first round yet" "$(NOLOG=1 PATH=$tmp/guard:$PATH t3_nodeguard | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["listed"], d["errors"])')" "False []"
expect "nodeguard: metrics not read" "$(NOMETRICS=1 PATH=$tmp/guard:$PATH t3_nodeguard | python3 -c 'import json,sys; print(json.load(sys.stdin)["held"])')" "None"
. scripts/tier3/lib.sh # t3_metrics back

# The spare helpers with a fake kubectl (the spare is worker8, or none when
# NOSPARE is set) and docker (node X's CPU set is 4,16).
mkdir -p "$tmp/spare"
cat >"$tmp/spare/kubectl" <<K
#!/bin/sh
echo "kubectl \$*" >>"$tmp/spare/calls"
case "\$*" in *"get nodes -l goim.io/spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker8 ;;
  *"get nodes -l goim.io/logic-spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker9 ;; esac
K
cat >"$tmp/spare/docker" <<K
#!/bin/sh
echo "docker \$*" >>"$tmp/spare/calls"
case "\$*" in "inspect -f {{.HostConfig.CpusetCpus}} X") echo 4,16 ;; "inspect "*) echo ;; esac
K
chmod +x "$tmp/spare"/*
spare() { rm -f "$tmp/spare/calls"; PATH=$tmp/spare:$PATH "$@"; echo "rc=$? $(grep -v 'get nodes' "$tmp/spare/calls" 2>/dev/null | paste -sd';' -)"; }
expect "spare: untaint" "$(spare t3_spare_untaint)" "rc=0 kubectl taint node goim-t3-worker8 goim.io/spare:NoSchedule-"
expect "spare: pinned to X's CPUs" "$(spare t3_spare_pin X)" \
  "rc=0 docker inspect -f {{.HostConfig.CpusetCpus}} X;docker update --cpuset-cpus 4,16 goim-t3-worker8"
expect "spare: a node without a CPU set fails" "$(spare t3_spare_pin Y)" "rc=1 docker inspect -f {{.HostConfig.CpusetCpus}} Y"
expect "spare: no spare, no untaint" "$(NOSPARE=1 spare t3_spare_untaint)" "rc=1 "
expect "spare: no spare, no pin" "$(NOSPARE=1 spare t3_spare_pin X)" "rc=1 "
expect "logic spare: untaint" "$(spare t3_logic_spare_untaint)" "rc=0 kubectl taint node goim-t3-worker9 goim.io/logic-spare:NoSchedule-"
expect "logic spare: none, no untaint" "$(NOSPARE=1 spare t3_logic_spare_untaint)" "rc=1 "

# Plan 6d3b: t3_node_line's jsonpath, run by the pinned kubectl on a local
# node object (a fake kubectl turns the get into kubectl patch --local).
cat >"$tmp/node.json" <<'J'
{"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"},
 "spec": {"taints": [{"key": "goim.io/role", "value": "gateway", "effect": "NoSchedule"}, {"key": "node.kubernetes.io/unreachable", "effect": "NoSchedule"}]},
 "status": {"conditions": [{"type": "MemoryPressure", "status": "Unknown", "lastTransitionTime": "2026-11-29T10:00:00Z"},
   {"type": "Ready", "status": "Unknown", "lastTransitionTime": "2026-11-29T10:00:50Z"}]}}
J
mkdir -p "$tmp/nl" && printf '#!/bin/sh\nexec %s patch --local -f %s --type=merge -p "{}" "$4" "$5"\n' "$K8S/kubectl" "$tmp/node.json" >"$tmp/nl/kubectl" && chmod +x "$tmp/nl/kubectl"
expect "node line: Ready's status and transition, the taint keys" "$(PATH=$tmp/nl:$PATH t3_node_line n1)" \
  "NODE|Unknown|2026-11-29T10:00:50Z|goim.io/role node.kubernetes.io/unreachable"

# t3_nodeloss: paused at 1000; Ready Unknown since 1042 (seen from 1045),
# the out-of-service taint from 1165, gw-0's uid u0 gone from 1181, its new
# uid Ready from 1190; IPVS gives u0's address weight 0 from 1047. A round
# without pods (1100) and one without the service (1030) are no evidence.
# Unpaused at 1300: Ready since 1309 (seen from 1310), untainted from 1317,
# the stale gateway running until 1330.
python3 - "$tmp/nl.txt" <<'PY'
import sys, time
iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
o = open(sys.argv[1], "w")
for t in list(range(1000, 1200)) + list(range(1300, 1340)):
    o.write("T %d\n" % t)
    if t < 1200 and t != 1100:
        if t <= 1180:
            o.write("POD|gw-0|u0|10.0.0.2|%s|%s\n" % ("true" if t < 1045 else "false", "x" if t >= 1165 else ""))
        elif t >= 1185:
            o.write("POD|gw-0|u1|10.0.0.9|%s|\n" % ("true" if t >= 1190 else "false"))
        o.write("POD|gw-1|u2|10.0.0.3|true|\n")
    if t < 1200 and t != 1030:
        o.write("TCP  AC120009:7850 lc\n  -> 0A000002:1F40 Masq %d 10 0\n  -> 0A000003:1F40 Masq 1 10 0\n" % (t < 1047))
    taints = "goim.io/role" + (" node.kubernetes.io/unreachable" if 1045 <= t < 1310 else "") + (" node.kubernetes.io/out-of-service" if 1165 <= t < 1317 else "")
    ready = "True|" + iso(0) if t < 1045 else ("Unknown|" + iso(1042) if t < 1310 else "True|" + iso(1309))
    o.write("NODE|%s|%s\n" % (ready, taints))
    if t >= 1300:
        o.write("STALE|%d\n" % (t <= 1330))
PY
expect "nodeloss: the chain, the LB, the recovery" "$(t3_nodeloss "$tmp/nl.txt" gw-0 172.18.0.9:30800 1000 1300)" \
  '{"unknown_s": 42, "taint_s": 123, "gone_s": 139, "ready_s": 148, "lb_out_s": 47, "back_s": 9, "untaint_s": 8, "stale_gone_s": 31}'
expect "nodeloss: no unpause, no recovery" "$(t3_nodeloss "$tmp/nl.txt" gw-0 172.18.0.9:30800 1000 | cut -c1-95)" \
  '{"unknown_s": 42, "taint_s": 123, "gone_s": 139, "ready_s": 148, "lb_out_s": 47, "back_s": null'
echo "T 5" >"$tmp/nl0.txt"
expect "nodeloss: nothing seen" "$(t3_nodeloss "$tmp/nl0.txt" gw-0 172.18.0.9:30800 1000 1300)" \
  '{"unknown_s": null, "taint_s": null, "gone_s": null, "ready_s": null, "lb_out_s": null, "back_s": null, "untaint_s": null, "stale_gone_s": null}'

# t3_buckets over two scrapes; t3_goroutines; t3_available.
expect "buckets: two scrapes summed, other lines left out" "$(printf 'goim_gateway_login_seconds_bucket{le="0.005"} 3\ngoim_gateway_login_seconds_bucket{le="+Inf"} 10\ngoim_gateway_login_seconds_count 10\ngoim_gateway_login_seconds_bucket{le="0.005"} 1\ngoim_gateway_login_seconds_bucket{le="+Inf"} 5\n' | t3_buckets goim_gateway_login_seconds)" \
  '{"0.005": 4, "+Inf": 15}'
expect "buckets: none" "$(echo x | t3_buckets goim_gateway_login_seconds)" null
printf '10.0.0.1 100\n10.0.0.2 90\n10.0.0.1 150\n10.0.0.2 \n10.0.0.2 95\n' >"$tmp/gr.txt"
expect "goroutines: first, max, the most growth" "$(t3_goroutines "$tmp/gr.txt")" \
  '{"first": {"10.0.0.1": 100, "10.0.0.2": 90}, "max": {"10.0.0.1": 150, "10.0.0.2": 95}, "growth": 50, "growth_by": {"10.0.0.1": 50, "10.0.0.2": 5}, "samples": 4}'
printf '10.0.0.1 100\n10.0.0.1 1.5e+02\n' >"$tmp/grf.txt"
expect "goroutines: a float value counts" "$(get "$(t3_goroutines "$tmp/grf.txt")" '(d["growth"], d["samples"])')" "(50, 2)"
expect "population: rate 0 refused" "$( (lg_start() { echo started; }; t3_population 10 0 x) 2>&1; echo "rc=$?")" \
  "t3_population: RATE must be at least 1
rc=1"
expect "goroutines: none" "$(: >"$tmp/gr0.txt"; t3_goroutines "$tmp/gr0.txt")" '{"first": {}, "max": {}, "growth": null, "growth_by": {}, "samples": 0}'
# t3_kick_targets: distinct targets of the queue depth gauge, per pod.
t3_metrics() { case $1 in 10.0.0.9) return 1 ;; 10.0.0.2) printf 'goim_logic_kick_attempts_total{attempt="first"} 5\n' ;;
  *) printf 'goim_logic_kick_queue_depth{target="a:1"} 0\ngoim_logic_kick_queue_depth{target="b:1"} 3\ngoim_logic_kick_queue_depth{target="a:1"} 1\ngoim_logic_kick_queue_depth_other{target="z"} 1\n' ;; esac; }
expect "kick targets: distinct, none, unanswered" "$(t3_kick_targets 10.0.0.1 10.0.0.2 10.0.0.9)" '{"10.0.0.1": 2, "10.0.0.2": 0, "10.0.0.9": null}'
# A re-read fills only the pods still unanswered: an answer is kept.
expect "kick targets merge: an answer kept, a null filled" "$(t3_kick_targets_merge '{"a": null, "b": 5}' '{"a": 6, "b": null}')" '{"a": 6, "b": 5}'
expect "kick targets merge: from null" "$(t3_kick_targets_merge null '{"a": 1}')" '{"a": 1}'
. scripts/tier3/lib.sh # t3_metrics back
python3 - "$tmp/av.txt" <<'PY'
import sys
o = open(sys.argv[1], "w")
up = lambda k, u="u%d": "POD|gw-%d|%s|ip|true|\n" % (k, u % k)
o.write("T 1\n" + "".join(up(k) for k in range(6)) + "PDB|6|1\n")
o.write("T 2\nPOD|gw-0|u0|ip|true|2026-11-29T00:00:00Z\n" + "".join(up(k) for k in range(1, 6)) + "PDB|5|0\n")
o.write("T 3\nPDB|5|0\n")
o.write("T 4\nPOD|gw-0|n0|ip|false|\n" + "".join(up(k) for k in range(1, 6)) + "PDB||\n")
PY
expect "available: the fewest up, uids, deleting rounds, the PDB" "$(t3_available "$tmp/av.txt")" \
  '{"rounds": 3, "min": 5, "at": 2, "uids": 7, "deleting": 1, "allowed": [0, 1]}'

# k8s-tools.sh: a failed kubectl download falls back to the node image,
# whose copy must pass the same SHA-256 (a fake curl that fails, a fake
# docker whose cp copies $SRC).
mkdir -p "$tmp/nonet"
printf '#!/bin/sh\necho "curl: (18) Transferred a partial file" >&2\nexit 18\n' >"$tmp/nonet/curl"
printf '#!/bin/sh\ncase "$1" in create) echo fakeid ;; cp) cp "$SRC" "$3" ;; esac\n' >"$tmp/nonet/docker"
chmod +x "$tmp/nonet"/*
tools() { rm -rf "$tmp/k8s" && mkdir -p "$tmp/k8s/bin" && cp "$K8S/kind" "$tmp/k8s/bin/" && env PATH="$tmp/nonet:$PATH" "$@" scripts/k8s-tools.sh "$tmp/k8s" 2>&1; }
out=$(tools SRC="$K8S/kubectl" K8S_NODE_IMAGE=img); expect "tools: node-image fallback exits 0" "$?" 0
contains "tools: kubectl came from the image" "$out" "kubectl from img"
contains "tools: the copied kubectl runs" "$out" "Client Version: v1.37.0"
out=$(tools SRC="$K8S/kind" K8S_NODE_IMAGE=img); expect "tools: a wrong binary from the image fails" "$?" 1
expect "tools: nothing left in bin" "$(ls -A "$tmp/k8s/bin" | paste -sd' ' -)" kind
out=$(tools SRC="$K8S/kubectl"); expect "tools: no K8S_NODE_IMAGE, no fallback" "$?" 1
contains "tools: curl's error is shown" "$out" "partial file"

echo "$fails failure(s)"
[ "$fails" -eq 0 ]
