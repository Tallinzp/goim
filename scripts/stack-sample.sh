# shellcheck shell=bash
# stack-sample.sh: a sampler for a scripts/stack.sh stack (messaging core
# plan 6d1): a background loop that every STACK_SAMPLE_EVERY seconds takes
# one tick of every source (each process's /metrics, loadgen's /stats, each
# shard primary's opcounters, Redis command stats, CPU and memory per
# process, per-CPU ticks) into time-series files, and a summary of any time
# window of them. stack.sh sources it; stack_down stops the loop.
#
#   stack_sample_start [NAME=PID[@ADDR]...]  # the loop, after stack_up; each NAME=PID adds a process
#                               #   to cpu-proc.txt, @ADDR also samples http://ADDR/stats (a loadgen
#                               #   control API: loadgen=$LG_PID@$(lg_control)); the extras are fixed
#                               #   for the loop's life. Refuses (1) if a sampler runs. Sets STACK_SAMPLER.
#   stack_sample_stop           # kills and reaps the loop; 1 with "stack: the sampler had already
#                               #   ended (pid N)" on stderr when it was dead before; 0 when none runs
#   stack_sample_tick T [SPECS...]  # one tick at unix second T (the loop calls it; usable alone)
#   stack_sample_summary NAME T0 T1 [SET=CPULIST...]  # the ticks T0 <= T <= T1: the full summary to
#                               #   $STACK_SAMPLE_DIR/summary-NAME.json, the small one printed
#
# Settings: STACK_SAMPLE_EVERY (seconds, default 10); STACK_SAMPLE_DIR
# (default $STACK_DIR/artifacts/samples); STACK_SAMPLE_CPUS (a CPU list: the
# loop pins itself with taskset -pc before its first tick, and every child
# inherits it).
#
# PIDs come from $STACK_DIR/pids/NAME (one file per running stack process,
# holding its PID): stack_start writes it (a restart included),
# stack_forget removes it. Each tick reads them anew, so a restarted
# process is followed under its new PID.
#
# Files in STACK_SAMPLE_DIR (T = the tick's unix seconds, the same in every
# file of one tick):
#
#   ticks.txt          one line per tick: T DURATION_MS SELF_TICKS (the loop shell's utime + stime +
#                      cutime + cstime: the sampler's own CPU with its finished children)
#   metrics-NAME.txt   per kept sample line of NAME's /metrics (NAME from stack_admins: logic, msg,
#                      gw-I; lines whose name starts with goim_, go_ or process_): T SERIES VALUE
#   loadgen-NAME.jsonl per tick: {"t": T, "stats": <GET /stats>}
#   mongo-ops.txt      per shard: T SHARD PRIMARY INSERT QUERY UPDATE DELETE GETMORE COMMAND, or
#                      T SHARD none (only with STACK_MSG=1)
#   redis.txt          per Redis node and command: T NODE CMD CALLS USEC (INFO commandstats)
#   cpu-proc.txt       per process: T NAME PID TICKS RSS_KB (utime + stime; VmRSS; the pid files
#                      read at this tick, then the extras)
#   cpu-set.txt        per CPU: T cpuN USER SYSTEM IDLE SOFTIRQ STEAL (user + nice, system,
#                      idle + iowait, irq + softirq, steal; as t2_cpustat_snap)
#   missed.txt         per failed source: T SOURCE (metrics-NAME, loadgen-NAME, mongo, redis-NODE,
#                      cpu-NAME)
#
# The ticks are the T values of ticks.txt (written last in a tick); lines of
# other files at another T are ignored, and so is a partial line (a file
# read while the sampler writes it). The summary (summary-NAME.json):
#   {"window_s", "ticks", "max_gap_s", "tick_ms_max", "tick_ms_mean", "missed": {SOURCE: n},
#    "counters": {NAME: {SERIES: {"delta", "per_s"}}}, "gauges": {NAME: {SERIES: {"last", "max"}}},
#    "cpu": {NAME: {"pids", "cpu_s", "cores", "rss_mb_max"}}, "sampler": {"cpu_s", "cores"},
#    "cpusets": {SET: {"cpus", "user_pct", "sys_pct", "softirq_pct", "idle_pct", "busy_cores"}},
#    "mongo": {SHARD: {"primaries", "no_primary", "covered_s", "per_s": {"insert", "query",
#              "update", "delete", "getmore", "command"}}},
#    "redis": {NODE: {CMD: {"calls_per_s", "usec_per_call"}}}, "loadgen": {NAME: {KEY: {"delta", "per_s"}}}}
# The printed small one has the same keys plus "full": "summary-NAME.json",
# its counters cut to goim_* series and its gauges to go_goroutines,
# go_memstats_heap_inuse_bytes and process_resident_memory_bytes.
# window_s = last tick - first tick; max_gap_s = the largest step between
# two ticks; tick_ms_max and tick_ms_mean are over the ticks' DURATION_MS;
# per_s = delta / window_s unless said otherwise. Counters are
# series whose name ends in _total, _count or _sum, every series seen in
# the window, a delta of 0 included; at a tick NAME answered without the
# series it counts as 0 (a labelled counter has no sample before its first
# increment, nor after a restart until it is used again); a tick NAME did
# not answer is skipped; a lower value is a reset and the new value counts. _bucket series are left out; the rest are gauges.
# CPU and opcounter steps count only between two samples of the same PID or
# the same answering primary; cores = cpu_s / window_s; opcounter per_s =
# counted delta / covered_s, the seconds of the counted steps (null when
# none counted). CPU sets: the step deltas over the set's CPUs, STEAL left
# out; *_pct = 100 x part / (USER + SYSTEM + IDLE + SOFTIRQ); busy_cores =
# (USER + SYSTEM + SOFTIRQ) / that total x the set's CPU count. Redis:
# usec_per_call is null without calls. Loadgen KEYs are the numeric leaves
# under messaging.sends_ok, sends_failed, received, pulls and skipped, named
# like sends_ok.group, counted as counters. A window with fewer than 2 ticks
# prints and writes {"window_s": 0, "ticks": N} only.

STACK_SAMPLER=""

# stack_sample_alive PID: PID runs and is not a zombie.
stack_sample_alive() {
  local st
  st=$(awk '{ n = length($0); while (n > 0 && substr($0, n, 1) != ")") n--
              print substr($0, n + 2, 1) }' "/proc/$1/stat" 2>/dev/null) || return 1
  [ -n "$st" ] && [ "$st" != Z ]
}

stack_sample_tick() {
  local t=$1 self=$BASHPID
  shift
  local dir=${STACK_SAMPLE_DIR:-$STACK_DIR/artifacts/samples} start=${EPOCHREALTIME/[^0-9]/}
  local name admin body spec pid addr f ticks rss node out
  mkdir -p "$dir"
  while read -r name admin; do
    if body=$(curl -sf -m 5 "http://$admin/metrics"); then
      awk -v t="$t" '$1 ~ /^(goim_|go_|process_)/ { print t, $0 }' <<<"$body" >>"$dir/metrics-$name.txt"
    else
      echo "$t metrics-$name" >>"$dir/missed.txt"
    fi
  done < <(stack_admins)
  for spec in "$@"; do
    [[ $spec == *@* ]] || continue
    name=${spec%%=*} addr=${spec#*@}
    if body=$(curl -sf -m 5 "http://$addr/stats") &&
      out=$(python3 -c 'import json, sys; print(json.dumps({"t": int(sys.argv[1]), "stats": json.loads(sys.argv[2])}))' "$t" "$body" 2>/dev/null); then
      echo "$out" >>"$dir/loadgen-$name.jsonl"
    else
      echo "$t loadgen-$name" >>"$dir/missed.txt"
    fi
  done
  if [ "${STACK_MSG:-0}" = 1 ]; then
    if out=$(timeout 5 "$STACK_DIR/bin/shards" ops -mongos "127.0.0.1:$((${STACK_PORT_BASE:-17000} + 40))" 2>/dev/null); then
      awk -v t="$t" 'NF { print t, $0 }' <<<"$out" >>"$dir/mongo-ops.txt"
    else
      echo "$t mongo" >>"$dir/missed.txt"
    fi
  fi
  for node in $(stack_redis_names); do
    if out=$(STACK_REDIS_TIMEOUT=2 stack_redis_node_cli "$node" info commandstats 2>/dev/null) &&
      [[ $out == *"# Commandstats"* ]]; then
      awk -F'[:,=]' -v t="$t" -v n="$node" '{ sub(/\r$/, "") } /^cmdstat_/ { print t, n, substr($1, 9), $3, $5 }' <<<"$out" >>"$dir/redis.txt"
    else
      echo "$t redis-$node" >>"$dir/missed.txt"
    fi
  done
  {
    for f in "$STACK_DIR"/pids/*; do
      [ -f "$f" ] && read -r pid <"$f" && echo "${f##*/}=$pid"
    done
    for spec in "$@"; do echo "${spec%%@*}"; done
  } | while IFS== read -r name pid; do
    ticks=$(stack_ticks "$pid")
    rss=$(awk '/^VmRSS:/ { print $2 }' "/proc/$pid/status" 2>/dev/null)
    if [ -n "$ticks" ] && [ -n "$rss" ]; then
      echo "$t $name $pid $ticks $rss" >>"$dir/cpu-proc.txt"
    else
      echo "$t cpu-$name" >>"$dir/missed.txt"
    fi
  done
  awk -v t="$t" '$1 ~ /^cpu[0-9]+$/ { print t, $1, $2 + $3, $4, $5 + $6, $7 + $8, $9 }' /proc/stat >>"$dir/cpu-set.txt"
  local end=${EPOCHREALTIME/[^0-9]/}
  echo "$t $(((end - start) / 1000)) $(awk '{ n = length($0); while (n > 0 && substr($0, n, 1) != ")") n--
    split(substr($0, n + 2), f, " "); print f[12] + f[13] + f[14] + f[15] }' "/proc/$self/stat")" >>"$dir/ticks.txt"
}

stack_sample_start() {
  if [ -n "$STACK_SAMPLER" ] && stack_sample_alive "$STACK_SAMPLER"; then
    echo "stack: a sampler already runs (pid $STACK_SAMPLER)" >&2
    return 1
  fi
  local every=${STACK_SAMPLE_EVERY:-10}
  mkdir -p "${STACK_SAMPLE_DIR:-$STACK_DIR/artifacts/samples}"
  local parent=$BASHPID
  (
    # A stop's SIGTERM ends the loop at once: the sleep (wait returns on a
    # signal), or the tick under way, cut after its current command; a cut
    # tick has no ticks.txt line (written last), so its other lines are
    # ignored. The loop also ends when the shell that started it is gone
    # (a run script killed with SIGKILL).
    sl=""
    trap '[ -n "$sl" ] && kill "$sl" 2>/dev/null; exit 0' TERM
    if [ -n "${STACK_SAMPLE_CPUS:-}" ]; then
      taskset -pc "$STACK_SAMPLE_CPUS" "$BASHPID" >/dev/null || echo "stack: the sampler could not pin itself to $STACK_SAMPLE_CPUS" >&2
    fi
    next=${EPOCHREALTIME/[^0-9]/}
    while :; do
      kill -0 "$parent" 2>/dev/null || exit 0
      stack_sample_tick "${EPOCHREALTIME%%[^0-9]*}" "$@"
      next=$((next + every * 1000000))
      now=${EPOCHREALTIME/[^0-9]/}
      if [ "$now" -ge "$next" ]; then
        next=$now # the tick overran: the next one at once
      else
        sleep "$(((next - now) / 1000000)).$(printf %06d $(((next - now) % 1000000)))" &
        sl=$!
        wait "$sl"
        sl=""
      fi
    done
  ) &
  STACK_SAMPLER=$!
}

stack_sample_stop() {
  [ -n "$STACK_SAMPLER" ] || return 0
  local pid=$STACK_SAMPLER rc=0
  STACK_SAMPLER=""
  if stack_sample_alive "$pid"; then
    kill -TERM "$pid" 2>/dev/null
  else
    echo "stack: the sampler had already ended (pid $pid)" >&2
    rc=1
  fi
  wait "$pid" 2>/dev/null
  return $rc
}

stack_sample_summary() {
  python3 - "${STACK_SAMPLE_DIR:-$STACK_DIR/artifacts/samples}" "$@" <<'PY'
import json, os, sys

d, name, t0, t1 = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
sets = [a.split("=", 1) for a in sys.argv[5:]]
hz = os.sysconf("SC_CLK_TCK")
full_name = "summary-%s.json" % name


def lines(fname):
    try:
        with open(os.path.join(d, fname)) as fh:
            return [l.rstrip("\n") for l in fh if l.strip()]
    except OSError:
        return []


def num(x):
    if x is None:
        return None
    x = round(x, 3)
    return int(x) if x == int(x) else x


def rows(fname, n):
    """(T, fields) of fname's lines of at least n fields with an integer T;
    a partial last line (the sampler writing it now) is skipped."""
    for l in lines(fname):
        f = l.split()
        if len(f) >= n:
            try:
                yield int(f[0]), f
            except ValueError:
                pass


def counter_delta(vals):
    """Sum of the steps of vals; a lower value is a reset: the new one counts."""
    tot = 0
    for a, b in zip(vals, vals[1:]):
        tot += b - a if b >= a else b
    return tot


self_ticks, tick_ms = {}, {}
for t, f in rows("ticks.txt", 3):
    if t0 <= t <= t1:
        try:
            self_ticks[t], tick_ms[t] = int(f[2]), int(f[1])
        except ValueError:
            pass
ticks = sorted(self_ticks)
if len(ticks) < 2:
    out = json.dumps({"window_s": 0, "ticks": len(ticks)})
    with open(os.path.join(d, full_name), "w") as fh:
        fh.write(out + "\n")
    print(out)
    sys.exit()
tickset = set(ticks)
window = ticks[-1] - ticks[0]
full = {"window_s": window, "ticks": len(ticks),
        "max_gap_s": max(b - a for a, b in zip(ticks, ticks[1:])),
        "tick_ms_max": max(tick_ms.values()), "tick_ms_mean": num(sum(tick_ms.values()) / len(tick_ms))}

missed = {}
for t, f in rows("missed.txt", 2):
    if t in tickset:
        missed[f[1]] = missed.get(f[1], 0) + 1
full["missed"] = missed


def counters_of(samples):
    """samples: {tick: {key: value}} of the ticks a source answered. Every
    key seen; a key absent at an answered tick counts 0 there (not yet
    created, or gone with a restart: the reset rule counts it)."""
    at = sorted(samples)
    out = {}
    for k in sorted({k for t in at for k in samples[t]}):
        delta = counter_delta([samples[t].get(k, 0) for t in at])
        out[k] = {"delta": num(delta), "per_s": num(delta / window)}
    return out


counters, gauges = {}, {}
for fname in sorted(os.listdir(d)):
    if not (fname.startswith("metrics-") and fname.endswith(".txt")):
        continue
    proc = fname[len("metrics-"):-len(".txt")]
    cs, gs = {}, {}
    for l in lines(fname):
        f = l.split(" ", 1)
        if len(f) < 2 or " " not in f[1]:
            continue
        try:
            t = int(f[0])
        except ValueError:
            continue
        if t not in tickset:
            continue
        series, v = f[1].rsplit(" ", 1)
        try:
            v = float(v)
        except ValueError:
            continue
        if v != v or v in (float("inf"), float("-inf")):
            continue
        base = series.split("{", 1)[0]
        if base.endswith("_bucket"):
            continue
        if base.endswith(("_total", "_count", "_sum")):
            cs.setdefault(t, {})[series] = v
        else:
            gs.setdefault(t, {})[series] = v
            cs.setdefault(t, {})
    counters[proc] = counters_of(cs)
    g = {}
    for t in sorted(gs):
        for k, v in gs[t].items():
            e = g.setdefault(k, {"last": v, "max": v})
            e["last"], e["max"] = v, max(e["max"], v)
    gauges[proc] = {k: {"last": num(e["last"]), "max": num(e["max"])} for k, e in g.items()}
full["counters"], full["gauges"] = counters, gauges

procs = {}
for t, f in rows("cpu-proc.txt", 5):
    if t in tickset:
        try:
            procs.setdefault(f[1], []).append((t, int(f[2]), int(f[3]), int(f[4])))
        except ValueError:
            pass
cpu = {}
for proc, ss in procs.items():
    ss.sort()
    pids, used = [], 0
    for t, pid, tk, rss in ss:
        if pid not in pids:
            pids.append(pid)
    for a, b in zip(ss, ss[1:]):
        if a[1] == b[1]:
            used += b[2] - a[2]
    cpu_s = used / hz
    cpu[proc] = {"pids": pids, "cpu_s": num(cpu_s), "cores": num(cpu_s / window),
                 "rss_mb_max": num(max(s[3] for s in ss) / 1024)}
full["cpu"] = cpu
st = [self_ticks[t] for t in ticks]
own = counter_delta(st) / hz  # a new loop shell restarts SELF: a reset
full["sampler"] = {"cpu_s": num(own), "cores": num(own / window)}


def cpulist(spec):
    out = []
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-")
            out.extend(range(int(a), int(b) + 1))
        elif part:
            out.append(int(part))
    return out


cpus = {}
for t, f in rows("cpu-set.txt", 6):
    if t in tickset:
        try:
            cpus.setdefault(f[1], {})[t] = [int(x) for x in f[2:6]]
        except ValueError:
            pass
cpusets = {}
for sname, spec in sets:
    lst = cpulist(spec)
    u = sy = idle = si = 0
    for c in lst:
        ss = cpus.get("cpu%d" % c, {})
        at = sorted(ss)
        for a, b in zip(at, at[1:]):
            x, y = ss[a], ss[b]
            u += y[0] - x[0]; sy += y[1] - x[1]; idle += y[2] - x[2]; si += y[3] - x[3]
    tot = u + sy + idle + si or 1
    cpusets[sname] = {"cpus": len(lst), "user_pct": num(100 * u / tot), "sys_pct": num(100 * sy / tot),
                      "softirq_pct": num(100 * si / tot), "idle_pct": num(100 * idle / tot),
                      "busy_cores": num((u + sy + si) / tot * len(lst))}
full["cpusets"] = cpusets

fields = ["insert", "query", "update", "delete", "getmore", "command"]
shards = {}
for t, f in rows("mongo-ops.txt", 3):
    if t not in tickset or (f[2] != "none" and len(f) < 9):
        continue
    try:
        shards.setdefault(f[1], []).append((t, f[2], [int(x) for x in f[3:9]] if f[2] != "none" else None))
    except ValueError:
        pass
mongo = {}
for sh, ss in sorted(shards.items()):
    ss.sort(key=lambda s: s[0])
    prim = []
    for s in ss:
        if s[1] != "none" and s[1] not in prim:
            prim.append(s[1])
    covered, delta = 0, [0] * 6
    for a, b in zip(ss, ss[1:]):
        if a[1] == "none" or a[1] != b[1]:
            continue
        covered += b[0] - a[0]
        delta = [dl + (y - x if y >= x else y) for dl, x, y in zip(delta, a[2], b[2])]
    mongo[sh] = {"primaries": prim, "no_primary": sum(1 for s in ss if s[1] == "none"), "covered_s": covered,
                 "per_s": {k: num(v / covered) if covered else None for k, v in zip(fields, delta)}}
full["mongo"] = mongo

nodes = {}
for t, f in rows("redis.txt", 5):
    if t in tickset:
        try:
            nodes.setdefault(f[1], {}).setdefault(t, {})[f[2]] = (int(f[3]), int(f[4]))
        except ValueError:
            pass
redis = {}
for node, samples in sorted(nodes.items()):
    at = sorted(samples)
    r = {}
    for cmd in sorted({c for t in at for c in samples[t]}):
        dc = du = 0
        vals = [samples[t].get(cmd, (0, 0)) for t in at]
        for (c1, u1), (c2, u2) in zip(vals, vals[1:]):
            if c2 >= c1 and u2 >= u1:
                dc += c2 - c1; du += u2 - u1
            else:
                dc += c2; du += u2
        r[cmd] = {"calls_per_s": num(dc / window), "usec_per_call": num(du / dc) if dc else None}
    redis[node] = r
full["redis"] = redis


def leaves(prefix, v, out):
    if isinstance(v, bool):
        return
    if isinstance(v, (int, float)):
        out[prefix] = v
    elif isinstance(v, dict):
        for k, x in v.items():
            leaves(prefix + "." + k, x, out)


loadgen = {}
for fname in sorted(os.listdir(d)):
    if not (fname.startswith("loadgen-") and fname.endswith(".jsonl")):
        continue
    samples = {}
    for l in lines(fname):
        try:
            j = json.loads(l)
        except ValueError:
            continue
        if j.get("t") not in tickset:
            continue
        m = (j.get("stats") or {}).get("messaging") or {}
        vals = {}
        for k in ("sends_ok", "sends_failed", "received", "pulls", "skipped"):
            if k in m:
                leaves(k, m[k], vals)
        samples[j["t"]] = vals
    loadgen[fname[len("loadgen-"):-len(".jsonl")]] = counters_of(samples)
full["loadgen"] = loadgen

with open(os.path.join(d, full_name), "w") as fh:
    json.dump(full, fh, sort_keys=True)
    fh.write("\n")
keep_g = ("go_goroutines", "go_memstats_heap_inuse_bytes", "process_resident_memory_bytes")
small = dict(full)
small["counters"] = {p: {k: v for k, v in c.items() if k.startswith("goim_")} for p, c in counters.items()}
small["gauges"] = {p: {k: v for k, v in g.items() if k.split("{", 1)[0] in keep_g} for p, g in gauges.items()}
small["full"] = full_name
print(json.dumps(small, sort_keys=True))
PY
}
