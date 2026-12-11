#!/usr/bin/env bash
# Tests for scripts/tier2/lib.sh that run on any machine (make test-scripts).
# The guard's verdicts are pure functions; result.json and the report are
# checked on a fake run that skips t2_init. Needs python3 to validate JSON.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
lib="$PWD/scripts/tier2/lib.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fails=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fails=$((fails + 1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got [$2], want [$3]"; fi; }
contains() { case "$2" in *"$3"*) ok "$1" ;; *) bad "$1: [$2] lacks [$3]" ;; esac; }
command -v python3 >/dev/null || { echo "lib_test: python3 is needed to validate JSON" >&2; exit 2; }
valid_json() { python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$1" 2>&1; }
# shellcheck source=lib.sh
. "$lib"

# The guard.
why=$(t2_guard_verdict "" 24 26); expect "guard: no GOIM_TEST_TIER is refused" "$?" 1
contains "guard: names GOIM_TEST_TIER" "$why" "GOIM_TEST_TIER=2"
t2_guard_verdict 1 24 26 >/dev/null; expect "guard: tier 1 is refused" "$?" 1
why=$(t2_guard_verdict 2 2 2); expect "guard: the dev machine is refused" "$?" 1
contains "guard: names the minimum" "$why" ">= 12 cores"
t2_guard_verdict 2 24 23 >/dev/null; expect "guard: 23GB is refused" "$?" 1
t2_guard_verdict 2 "" 26 >/dev/null; expect "guard: unknown cores are refused" "$?" 1
t2_guard_verdict 2 24 26 >/dev/null; expect "guard: the Tier 2 host passes" "$?" 0
why=$(T2_TIER=3 t2_guard_verdict 2 24 26); expect "guard: a Tier 3 script refuses GOIM_TEST_TIER=2" "$?" 1
contains "guard: Tier 3 names its tier" "$why" "GOIM_TEST_TIER=3 make test-tier3"
T2_TIER=3 t2_guard_verdict 3 24 26 >/dev/null; expect "guard: Tier 3 on the Tier 2 host passes" "$?" 0
t2_kind_verdict "" "" >/dev/null; expect "kind: none passes" "$?" 0
t2_kind_verdict "" "kind-control-plane" >/dev/null; expect "kind: a leftover container is refused" "$?" 1
t2_kind_verdict "goim" "" >/dev/null; expect "kind: a cluster is refused" "$?" 1

# t2_init refuses before writing anything.
err=$(cd "$tmp" && git init -q . && GOIM_TEST_TIER= bash -c ". '$lib'; t2_init x" 2>&1); rc=$?
expect "init: refused without GOIM_TEST_TIER exits 2" "$rc" 2
contains "init: says why" "$err" "GOIM_TEST_TIER=2"
expect "init: nothing written" "$(ls "$tmp")" ""
if [ "$(getconf _NPROCESSORS_ONLN)" -lt 12 ]; then
  (cd "$tmp" && GOIM_TEST_TIER=2 bash -c ". '$lib'; t2_init x" >/dev/null 2>&1); expect "init: this small host is refused" "$?" 2
fi

# JSON strings.
expect "json: escapes" "$(t2_json_str $'a"b\\c\nd\te\001')" '"a\"b\\c\nd\te"'
expect "json: invalid UTF-8 is dropped" "$(t2_json_str $'a\xffb\xc3')" '"ab"'
expect "json: UTF-8 is kept" "$(t2_json_str 'é—x')" '"é—x"'

# fake_run BODY: a scenario run without t2_init; prints its exit code.
fake_run() {
  rm -rf "$tmp/run" && mkdir -p "$tmp/run/out"
  (
    T2_SCENARIO=fake T2_OUT="$tmp/run/out" T2_REPORT="$tmp/run/out.report.txt" T2_CORES=24 T2_MEM_GB=26 T2_T0=$SECONDS
    t2_traps
    t2_report_extra() { t2_section "extra"; echo "extra section"; }
    eval "$1"
  ) >"$tmp/run/stdout" 2>&1
  echo $?
}

rc=$(fake_run 't2_check a true "\"n\": 3"; t2_check b true; t2_duration tests 4; t2_field redis "\"7.4.11\""; t2_not_covered "x \"y\""; t2_finish')
expect "finish: all pass exits 0" "$rc" 0
expect "finish: result.json is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
r=$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["schema"], d["pass"], d["checks"]["a"]["n"], d["duration_s"]["tests"], d["redis"], d["not_covered"][0])' "$tmp/run/out/result.json")
expect "finish: result fields" "$r" '1 True 3 4 7.4.11 x "y"'
contains "report: has result.json" "$(cat "$tmp/run/out.report.txt")" '"scenario": "fake"'
contains "report: has the extra section" "$(cat "$tmp/run/out.report.txt")" "extra section"

rc=$(fake_run 't2_check a true; t2_check b false "\"why\": \"x\""; t2_finish')
expect "finish: a failed check exits 1" "$rc" 1
expect "finish: failed run is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
contains "finish: pass false" "$(cat "$tmp/run/out/result.json")" '"pass": false,'

rc=$(fake_run 't2_finish'); expect "finish: no checks exits 1" "$rc" 1
expect "finish: empty run is JSON" "$(valid_json "$tmp/run/out/result.json")" ""

rc=$(fake_run 't2_check a maybe'); expect "check: a bad pass value stops the run" "$rc" 1

rc=$(fake_run 't2_on_exit "echo first >>$tmp/run/hooks"; t2_on_exit "echo second >>$tmp/run/hooks"; exit 7')
expect "exit: an early stop keeps its exit code" "$rc" 7
expect "exit: hooks run newest first" "$(paste -sd' ' "$tmp/run/hooks")" "second first"
contains "exit: the report shows the stop" "$(cat "$tmp/run/out.report.txt")" '"stopped": {"exit": 7}'
rc=$(fake_run 't2_refuse "refused: no room"; t2_check a true')
expect "refuse: exits 2" "$rc" 2
contains "refuse: the report says why" "$(cat "$tmp/run/out.report.txt")" "refused: no room"
for sig in TERM INT; do
  rc=$(fake_run 't2_on_exit "echo hook >>$tmp/run/hooks"; kill -'$sig' $BASHPID; sleep 5')
  expect "exit: SIG$sig runs the hooks" "$(cat "$tmp/run/hooks" 2>/dev/null)" hook
  [ -s "$tmp/run/out.report.txt" ] && ok "exit: SIG$sig writes the report" || bad "exit: SIG$sig wrote no report"
  contains "exit: SIG$sig says the teardown has started" "$(cat "$tmp/run/stdout")" "stopping: "
done
rc=$(fake_run 'exit 7')
expect "exit: an early exit is not announced as a stop" "$(grep -c 'stopping: ' "$tmp/run/stdout")" 0
# A second Ctrl-C or SIGTERM during teardown must not cut it short.
rc=$(fake_run 't2_on_exit "echo first >>$tmp/run/hooks"; t2_on_exit "kill -TERM \$BASHPID; echo second >>$tmp/run/hooks"; exit 3')
expect "exit: a signal during teardown keeps the exit code" "$rc" 3
expect "exit: a signal during teardown runs every hook" "$(paste -sd' ' "$tmp/run/hooks" 2>/dev/null)" "second first"
[ -s "$tmp/run/out.report.txt" ] && ok "exit: a signal during teardown writes the report" || bad "exit: a signal during teardown wrote no report"

# result.json is written however the run ends after t2_init (P6a1I-1).
stopped() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["pass"], d.get("stopped"), d.get("refused"), sorted(d["checks"]))' "$tmp/run/out/result.json" 2>&1; }
rc=$(fake_run 't2_check a true; exit 1')
expect "stopped: an early exit keeps its code" "$rc" 1
expect "stopped: result.json is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
expect "stopped: pass false, exit code, checks so far" "$(stopped)" "False {'exit': 1} None ['a']"
rc=$(fake_run 't2_refuse "refused: no \"room\""')
expect "stopped: a late refusal exits 2" "$rc" 2
expect "stopped: result.json names the refusal" "$(stopped)" "False None refused: no \"room\" []"
rc=$(fake_run 'kill -TERM $BASHPID; sleep 5')
expect "stopped: SIGTERM exits 143" "$rc" 143
expect "stopped: SIGTERM is recorded" "$(stopped)" "False {'exit': 143} None []"
# A signal while t2_finish writes result.json (git status is slow on a big
# checkout) must not leave a half or "pass": true file behind.
mkdir -p "$tmp/slowgit"
printf '#!/bin/sh\n[ "$1" = status ] && sleep 2\nexec %s "$@"\n' "$(command -v git)" >"$tmp/slowgit/git"
chmod +x "$tmp/slowgit/git"
rc=$(fake_run 'PATH="$tmp/slowgit:$PATH"; t2_check a true; me=$BASHPID; (sleep 1; kill -TERM $me) & t2_finish')
expect "stopped: SIGTERM during t2_finish exits 143" "$rc" 143
expect "stopped: SIGTERM during t2_finish leaves valid JSON" "$(valid_json "$tmp/run/out/result.json")" ""
expect "stopped: SIGTERM during t2_finish is recorded" "$(stopped)" "False {'exit': 143} None ['a']"
# A scenario that ends without t2_finish has not passed: exit 1, not 0.
rc=$(fake_run 't2_check a true')
expect "stopped: ending without t2_finish exits 1" "$rc" 1
expect "stopped: ending without t2_finish is recorded" "$(stopped)" "False {'exit': 1, 'detail': 'ended without t2_finish'} None ['a']"
rc=$(fake_run 't2_check a true; t2_finish')
expect "stopped: a finished run is not marked stopped" "$(stopped)" "True None None ['a']"

# The report names the changed files, at most 20 (P6a1I-6).
mkdir -p "$tmp/repo" && (cd "$tmp/repo" && git init -q . && touch stray.txt)
rc=$(fake_run 'cd "$tmp/repo"; t2_check a true; t2_finish')
report=$(cat "$tmp/run/out.report.txt")
contains "report: dirty count" "$report" "dirty:   1 changed files"
contains "report: names the changed file" "$report" "?? stray.txt"
(cd "$tmp/repo" && for i in $(seq 25); do touch "f$i"; done)
rc=$(fake_run 'cd "$tmp/repo"; t2_check a true; t2_finish')
report=$(cat "$tmp/run/out.report.txt")
expect "report: at most 20 changed files" "$(grep -c '^ *?? ' <<<"$report")" 20
contains "report: says how many more" "$report" "… 6 more"

# Run recording.
expect "cpulist: expands ranges" "$(t2_cpulist_expand 4-6,9,16-17)" "4 5 6 9 16 17"
t2_mem_verdict 10 12 >/dev/null; expect "mem: enough passes" "$?" 0
why=$(t2_mem_verdict 10 5); expect "mem: too little is refused" "$?" 1
contains "mem: says what to do" "$why" "close the desktop apps"
printf '%s\n' "10 7 1 100 50 java" "11 7 1 200 10 chrome" "12 99 1 300 5 ours" "13 7 2 400 3 kworker" >"$tmp/before"
printf '%s\n' "10 7 1 100 250 java" "11 7 1 200 60 chrome" "12 99 1 300 900 ours" "13 7 2 400 103 kworker" \
  "14 7 1 500 20 new_proc" "15 7 1 999 5 reused_pid" >"$tmp/after"
expect "cpu delta: outside, kernel threads, top" "$(t2_cpu_delta "$tmp/before" "$tmp/after" 99 100)" \
  '2.8 1.0 [{"comm": "java", "cpu_s": 2.0}, {"comm": "chrome", "cpu_s": 0.5}, {"comm": "new_proc", "cpu_s": 0.2}, {"comm": "reused_pid", "cpu_s": 0.1}]'
expect "cpu delta: several groups are ours" "$(t2_cpu_delta "$tmp/before" "$tmp/after" "99 7" 100)" '0.0 0.0 []'
expect "procs: our group is this shell's" "$(t2_pgid $$)" "$(ps -o pgid= -p $$ | tr -d ' ')"

# The real thing: 1.2s of CPU in another process group counts, 1.2s in
# ours does not (EPOCHREALTIME: SECONDS is too coarse). Named copies of
# bash tell them apart from whatever else runs; both outlive the window,
# since a process that exits inside it is not seen.
ln -s "$(command -v bash)" "$tmp/t2outside"
ln -s "$(command -v bash)" "$tmp/t2ours"
ln -s "$(command -v bash)" "$tmp/t2stack"
rc=$(fake_run '
  t2_record_start
  setsid "$tmp/t2outside" -c "end=\$((\${EPOCHREALTIME/./} + 1200000)); while ((\${EPOCHREALTIME/./} < end)); do :; done; sleep 30; true" & other=$!
  "$tmp/t2ours" -c "end=\$((\${EPOCHREALTIME/./} + 1200000)); while ((\${EPOCHREALTIME/./} < end)); do :; done; sleep 30; true" & mine=$!
  # A stack process: its own process group (Ctrl-C), registered as ours.
  setsid "$tmp/t2stack" -c "end=\$((\${EPOCHREALTIME/./} + 1200000)); while ((\${EPOCHREALTIME/./} < end)); do :; done; sleep 30; true" & stack=$!
  T2_OURS_PGIDS+=("$stack")
  sleep 2.7
  t2_record_end
  echo "[${T2_SAMPLER:-}]" >"$tmp/run/sampler"
  kill $other $mine $stack
  t2_finish')
expect "record: result.json is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
r=$(python3 -c '
import json,sys
d = json.load(open(sys.argv[1])); b = d["background"]
top = {t["comm"]: t["cpu_s"] for t in b["top_outside"]}
print(top.get("t2outside", 0) >= 0.5, "t2ours" not in top, "t2stack" not in top, b["outside_user_cpu_s"] >= 0.5, "no_swap_in" in d["checks"], b["window_s"] >= 2)' "$tmp/run/out/result.json")
expect "record: the other group counts, ours and the registered groups do not" "$r" "True True True True True True"
[ -s "$tmp/run/out/background-before.txt" ] && ok "record: background-before.txt" || bad "record: background-before.txt missing"
expect "record: no sampler pid is left for the exit hook to kill" "$(cat "$tmp/run/sampler")" "[]"

# Named windows (P6a1I-3): each gets its own members, checks and files.
rc=$(fake_run 't2_record_start warm; sleep 0.2; t2_record_end warm; t2_record_start load; sleep 0.2; t2_record_end load; t2_finish')
expect "windows: two named windows pass" "$rc" 0
expect "windows: result.json is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
r=$(python3 -c '
import json,sys
d = json.load(open(sys.argv[1]))
print(sorted(k for k in d if k.startswith("background")), sorted(d["checks"]))' "$tmp/run/out/result.json" 2>&1)
expect "windows: members and checks per name" "$r" "['background_load', 'background_warm'] ['no_swap_in_load', 'no_swap_in_warm']"
[ -s "$tmp/run/out/background-before-warm.txt" ] && [ -s "$tmp/run/out/background-before-load.txt" ] && ok "windows: background-before-NAME.txt" || bad "windows: background-before-NAME.txt missing: $(ls "$tmp/run/out")"
rc=$(fake_run 't2_record_start a; t2_record_start b; echo reached')
expect "windows: overlapping windows stop the run" "$rc" 1
contains "windows: says why" "$(cat "$tmp/run/stdout")" "already open"
grep -q reached "$tmp/run/stdout" && bad "windows: the run went on after an overlap" || ok "windows: the run stops at the overlap"
rc=$(fake_run 't2_record_end x'); expect "windows: ending a window that is not open stops the run" "$rc" 1
contains "windows: says no window is open" "$(cat "$tmp/run/stdout")" "no such window open"
rc=$(fake_run 't2_record_start a; t2_record_end b'); expect "windows: ending another window stops the run" "$rc" 1

# A name used twice is a programming error: the run stops (exit 1).
for dup in "t2_check a true; t2_check a false" "t2_field x 1; t2_field x 2" "t2_duration t 1; t2_duration t 2" \
  "t2_field pass true" "t2_duration total 3" "t2_record_start; t2_record_end; t2_record_start; t2_record_end"; do
  rc=$(fake_run "$dup; echo reached")
  expect "dup: '$dup' stops the run" "$rc" 1
  grep -q reached "$tmp/run/stdout" && bad "dup: '$dup' went on" || ok "dup: '$dup' stops at once"
  contains "dup: '$dup' says why" "$(cat "$tmp/run/stdout")" "already used"
  expect "dup: '$dup' result.json is JSON" "$(valid_json "$tmp/run/out/result.json")" ""
done

# Host setup.
mkdir -p "$tmp/hs"
mkdir -p "$tmp/hs/root/etc/systemd/system/user@.service.d"
echo old >"$tmp/hs/root/etc/systemd/system/user@.service.d/90-goim-tier2.conf"
(cd "$tmp/hs" && "$OLDPWD/scripts/tier2/host-setup.sh" --root "$tmp/hs/root" --user alice --uid 1001) >"$tmp/hs/out" 2>&1
expect "setup: test mode exits 0" "$?" 0
expect "setup: sudoers line" "$(cat "$tmp/hs/root/etc/sudoers.d/goim-netdrop")" "alice ALL=(root) NOPASSWD: /usr/local/sbin/goim-netdrop, /usr/local/sbin/goim-srcaddr"
expect "setup: sudoers mode" "$(stat -c %a "$tmp/hs/root/etc/sudoers.d/goim-netdrop")" 440
expect "setup: helper mode" "$(stat -c %a "$tmp/hs/root/usr/local/sbin/goim-netdrop")" 755
expect "setup: Tier 3 helper mode" "$(stat -c %a "$tmp/hs/root/usr/local/sbin/goim-srcaddr")" 755
expect "setup: nofile hard limit" "$(cat "$tmp/hs/root/etc/security/limits.d/90-goim-tier2.conf")" "alice hard nofile 2097152"
expect "setup: alice's user manager's nofile" "$(grep LimitNOFILE "$tmp/hs/root/etc/systemd/system/user@1001.service.d/90-goim-tier2.conf")" "LimitNOFILE=1024:2097152"
expect "setup: every user's drop-in removed" "$([ -e "$tmp/hs/root/etc/systemd/system/user@.service.d" ] || echo gone)" gone
expect "setup: sysctl.conf as is on a host with nothing higher" "$(cmp -s scripts/tier2/sysctl.conf "$tmp/hs/root/etc/sysctl.d/90-goim-tier2.conf" && echo same)" same
again=$(scripts/tier2/host-setup.sh --root "$tmp/hs/root" --user alice --uid 1001 | grep -c '^unchanged')
expect "setup: idempotent" "$again" 7
scripts/tier2/host-setup.sh --root "$tmp/hs/root" --user 'a b' >/dev/null 2>&1; expect "setup: odd user refused" "$?" 2
# A host whose systemd raised fs.nr_open at boot, and one lower tcp_mem field.
mkdir -p "$tmp/hs2/root/proc/sys/fs" "$tmp/hs2/root/proc/sys/net/ipv4"
echo 1073741816 >"$tmp/hs2/root/proc/sys/fs/nr_open"
printf '4194304\t1000000\t4194304\n' >"$tmp/hs2/root/proc/sys/net/ipv4/tcp_mem"
scripts/tier2/host-setup.sh --root "$tmp/hs2/root" --user alice --uid 1001 >/dev/null 2>&1
f=$tmp/hs2/root/etc/sysctl.d/90-goim-tier2.conf
expect "setup: a higher nr_open is not lowered" "$(grep "^# fs.nr_open" "$f")" "# fs.nr_open: the host's 1073741816 is higher, not lowered"
expect "setup: a lower field keeps the key" "$(grep -c '^net.ipv4.tcp_mem = ' "$f")" 1
scripts/tier2/host-setup.sh --root "$tmp/hs/root" >/dev/null 2>&1 </dev/null; rc=$?
[ -n "${SUDO_USER:-}" ] || expect "setup: no user refused" "$rc" 2
# A fake /proc/sys and /sys/module that match sysctl.conf, then break them.
fake=$tmp/fake
while IFS='=' read -r k v; do
  k=${k// /}; mkdir -p "$fake/proc/$(dirname "${k//.//}")"; echo "${v# }" >"$fake/proc/${k//.//}"
done < <(grep -vE '^[[:space:]]*(#|$)' scripts/tier2/sysctl.conf)
for m in $(grep -vE '^[[:space:]]*(#|$)' scripts/tier2/modules.conf); do mkdir -p "$fake/mod/$m"; done
cp scripts/tier2/goim-netdrop "$fake/netdrop"
cp scripts/tier2/goim-srcaddr "$fake/srcaddr"
expect "setup check: a set-up host" "$(t2_host_setup_missing scripts/tier2 "$fake/proc" "$fake/mod" "$fake/netdrop" "$fake/srcaddr")" ""
printf '1048576\t1000000\t2097152\n' >"$fake/proc/net/ipv4/tcp_mem"
echo 262144 >"$fake/proc/net/netfilter/nf_conntrack_max"
rmdir "$fake/mod/ip_vs"
echo "# old" >>"$fake/netdrop"
rm "$fake/srcaddr"
m=$(t2_host_setup_missing scripts/tier2 "$fake/proc" "$fake/mod" "$fake/netdrop" "$fake/srcaddr")
contains "setup check: low conntrack" "$m" "sysctl net.netfilter.nf_conntrack_max is 262144, want >= 4194304"
contains "setup check: one low tcp_mem field" "$m" "sysctl net.ipv4.tcp_mem is 1048576 1000000 2097152"
contains "setup check: module" "$m" "module ip_vs is not loaded"
contains "setup check: outdated helper" "$m" "differs from scripts/tier2/goim-netdrop"
contains "setup check: Tier 3's helper missing" "$m" "$fake/srcaddr is missing"
expect "setup check: nothing else" "$(echo "$m" | wc -l)" 5
t2_netdrop_leftover "" >/dev/null; expect "leftover: no rules pass" "$?" 0
why=$(t2_netdrop_leftover "-A INPUT -i lo -p tcp -m tcp --dport 17100 -m comment --comment goim-netdrop -j DROP"); expect "leftover: a rule is refused" "$?" 1
contains "leftover: says how to remove it" "$why" "sudo -n /usr/local/sbin/goim-netdrop flush"

# goim-srcaddr (Plan 6d1) prints its addresses and refuses anything else.
expect "srcaddr: add" "$(scripts/tier2/goim-srcaddr --print add br-0123456789ab 2)" \
"ip addr replace 198.18.0.2/32 dev br-0123456789ab
ip addr replace 198.18.0.3/32 dev br-0123456789ab"
for args in "add br-0123456789ab 254" "add br-0123456789ab 0" "add br-0123456789ab 07" "add eth0 1" "add br-0123456789AB 1" "del br-0123456789ab" "flush br-0123456789ab"; do
  # shellcheck disable=SC2086
  scripts/tier2/goim-srcaddr --print $args >/dev/null 2>&1; expect "srcaddr: refuses $args" "$?" 2
done
scripts/tier2/goim-srcaddr list br-0123456789ab >/dev/null 2>&1; expect "srcaddr: refuses a bridge that does not exist" "$?" 1

# goim-netdrop prints its rules and refuses anything else.
expect "netdrop: add" "$(scripts/tier2/goim-netdrop --print add 21100)" \
"iptables -w -I INPUT -i lo -p tcp --dport 21100 -m comment --comment goim-netdrop -j DROP
iptables -w -I INPUT -i lo -p tcp --sport 21100 -m comment --comment goim-netdrop -j DROP"
contains "netdrop: del" "$(scripts/tier2/goim-netdrop --print del 21100)" "iptables -w -D INPUT -i lo -p tcp --dport 21100"
# NOTRACK for the stack's ports on lo (#123): both directions, both chains a
# loopback packet meets, the range lib.sh's guard checks the ports against.
expect "netdrop: notrack" "$(scripts/tier2/goim-netdrop --print notrack)" \
"iptables -w -t raw -I PREROUTING -i lo -p tcp --dport 17000:17199 -m comment --comment goim-notrack -j CT --notrack
iptables -w -t raw -I PREROUTING -i lo -p tcp --sport 17000:17199 -m comment --comment goim-notrack -j CT --notrack
iptables -w -t raw -I OUTPUT -o lo -p tcp --dport 17000:17199 -m comment --comment goim-notrack -j CT --notrack
iptables -w -t raw -I OUTPUT -o lo -p tcp --sport 17000:17199 -m comment --comment goim-notrack -j CT --notrack"
contains "netdrop: notrack covers lib.sh's range" "$(scripts/tier2/goim-netdrop --print notrack)" "--dport $T2_NOTRACK_LO:$T2_NOTRACK_HI "
t2_notrack_covers 17000 >/dev/null; expect "notrack range: the default base" "$?" 0
t2_notrack_covers 17067 >/dev/null; expect "notrack range: 4 gateways' last port is 17199" "$?" 0
why=$(t2_notrack_covers 17068); expect "notrack range: past the end refused" "$?" 1
contains "notrack range: says the range" "$why" "17000-17199"
t2_notrack_covers 16999 >/dev/null; expect "notrack range: below refused" "$?" 1
why=$(t2_notrack_covers 17x00 2>&1); expect "notrack range: not a number refused" "$?" 1
contains "notrack range: not a number says so" "$why" "STACK_PORT_BASE 17x00 is not a port number"
for bad_args in "add 80" "add 01167" "add 70000" "add 21100x" "add" "add 1 2" "drop 21100" "--print flush" "notrack 17000" "notrack-check x" "--print notrack-check"; do
  # shellcheck disable=SC2086
  scripts/tier2/goim-netdrop $bad_args >/dev/null 2>&1; expect "netdrop: refuses '$bad_args'" "$?" 2
done
# Without root, iptables fails: list and flush must say so, not exit 0.
if [ "$(id -u)" != 0 ]; then
  for c in list flush notrack notrack-check; do
    scripts/tier2/goim-netdrop $c >/dev/null 2>&1 && bad "netdrop: $c exits 0 when iptables fails" || ok "netdrop: $c fails when iptables fails"
  done
fi

# Per CPU set: user, system and softirq shares of the set's time, and the
# softnet drops and budget squeezes on its CPUs, between two snapshots (run 15:
# loadgen stalled while its averaged CPU looked idle). softnet_stat is hex.
printf '%s\n' 'cpu  1 1 1 1 1 1 1 1' 'cpu0 100 0 50 800 0 0 50 0' 'cpu1 100 0 50 800 0 0 50 0' 'cpu2 0 0 0 1000 0 0 0 0' >"$tmp/stat0"
printf '%s\n' 'cpu  1 1 1 1 1 1 1 1' 'cpu0 400 0 150 900 0 0 550 0' 'cpu1 400 0 150 900 0 0 550 0' 'cpu2 0 0 0 2000 0 0 0 0' >"$tmp/stat1"
printf '%s\n' '00000010 00000000 00000001 0 0 0 0 0 0 0 0 0 00000000' '00000010 00000000 00000002 0 0 0 0 0 0 0 0 0 00000001' '00000010 00000000 00000000 0 0 0 0 0 0 0 0 0 00000002' >"$tmp/softnet0"
printf '%s\n' '000000ff 00000003 00000011 0 0 0 0 0 0 0 0 0 00000000' '000000ff 00000000 0000000a 0 0 0 0 0 0 0 0 0 00000001' '00000010 00000000 00000000 0 0 0 0 0 0 0 0 0 00000002' >"$tmp/softnet1"
t2_cpustat_snap "$tmp/snap0" "$tmp/stat0" "$tmp/softnet0"
t2_cpustat_snap "$tmp/snap1" "$tmp/stat1" "$tmp/softnet1"
expect "cpusets: shares and softnet per set" "$(T2_CPUS_GATEWAY=2 T2_CPUS_LOGIC=2 T2_CPUS_LOADGEN=0-1 t2_cpusets_json "$tmp/snap0" "$tmp/snap1")" \
  '{"gateway": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}, "logic": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}, "loadgen": {"cpus": 2, "user_pct": 30.0, "sys_pct": 10.0, "softirq_pct": 50.0, "idle_pct": 10.0, "softnet_dropped": 3, "softnet_squeezed": 24}}'
expect "cpusets: the msg set when T2_CPUS_MSG is set" "$(T2_CPUS_MSG=2 T2_CPUS_GATEWAY=2 T2_CPUS_LOGIC=2 T2_CPUS_LOADGEN=0-1 t2_cpusets_json "$tmp/snap0" "$tmp/snap1")" \
  '{"gateway": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}, "logic": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}, "loadgen": {"cpus": 2, "user_pct": 30.0, "sys_pct": 10.0, "softirq_pct": 50.0, "idle_pct": 10.0, "softnet_dropped": 3, "softnet_squeezed": 24}, "msg": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}}'
expect "cpusets: a missing snapshot is null" "$(T2_CPUS_GATEWAY=2 T2_CPUS_LOGIC=2 T2_CPUS_LOADGEN=0-1 t2_cpusets_json "$tmp/none" "$tmp/snap1")" null

# Kernel TCP counters between two snapshots, by name (run 16: dials timed
# out with loadgen 76% idle; only boot totals were known).
printf '%s\n' 'TcpExt: ListenOverflows TCPSynRetrans PAWSActive' 'TcpExt: 1 100 5' 'IpExt: InNoRoutes' 'IpExt: 1' >"$tmp/netstat0"
printf '%s\n' 'TcpExt: ListenOverflows TCPSynRetrans PAWSActive' 'TcpExt: 1 350 9' 'IpExt: InNoRoutes' 'IpExt: 7' >"$tmp/netstat1"
printf '%s\n' 'Tcp: RtoAlgorithm AttemptFails EstabResets' 'Tcp: 1 10 3' >"$tmp/snmp0"
printf '%s\n' 'Tcp: RtoAlgorithm AttemptFails EstabResets' 'Tcp: 1 25 3' >"$tmp/snmp1"
t2_tcpstat_snap "$tmp/tcp0" "$tmp/netstat0" "$tmp/snmp0"
t2_tcpstat_snap "$tmp/tcp1" "$tmp/netstat1" "$tmp/snmp1"
expect "tcpstat: deltas of the named counters" "$(T2_TCPSTAT_NAMES="TCPSynRetrans PAWSActive ListenOverflows AttemptFails EstabResets NoSuchCounter" t2_tcpstat_json "$tmp/tcp0" "$tmp/tcp1")" \
  '{"TCPSynRetrans": 250, "PAWSActive": 4, "ListenOverflows": 0, "AttemptFails": 15, "EstabResets": 0, "NoSuchCounter": null}'
expect "tcpstat: a missing snapshot is null" "$(t2_tcpstat_json "$tmp/none" "$tmp/tcp1")" null

# The lease renewals a window must hold (P6b2b-slowI-5): one call can end
# up to 5s after its tick, and a short window still needs its one renewal.
expect "lease floor: 16s, 53s, 66s, 5s" "$(t2_lease_floor 16) $(t2_lease_floor 53) $(t2_lease_floor 66) $(t2_lease_floor 5)" "1 4 6 0"

# The helpers moved here from floods.sh (Plan 6b3c). t2_kill_tree: no
# process of a subshell tree is left (6b3b4 final review M4).
(sleep 30 & (sleep 30 & wait) & wait) >/dev/null 2>&1 & tree=$!
sleep 0.2
kids=$(pgrep -P "$tree"); kids="$kids $(for p in $kids; do pgrep -P "$p"; done)"
t2_kill_tree "$tree"; sleep 0.2
left=0; for p in $tree $kids; do kill -0 "$p" 2>/dev/null && left=$((left + 1)); done
[ "$(echo $kids | wc -w)" -eq 3 ] && expect "kill_tree: no process of the tree is left" "$left" 0 || bad "kill_tree: the test tree isn't 4 processes"
kill $tree $kids 2>/dev/null
# t2_gws_delta: per gateway; a key null in A counts as 0, one null in B
# stays null, a gateway missing in A is null.
expect "gws_delta: per gateway" "$(t2_gws_delta '{"gw-0": {"a": 1, "b": null, "c": 5}}' '{"gw-0": {"a": 4, "b": 2, "c": null}, "gw-1": {"a": 1}}')" \
  '{"gw-0": {"a": 3, "b": 2, "c": null}, "gw-1": null}'
expect "gws_delta: unreadable" "$(t2_gws_delta '{' '{}')" null
# t2_set_ticks: busy and total of the listed CPUs only.
printf '%s\n' 'cpu  9 9 9 9 9 9 9 9' 'cpu0 1 2 3 4 5 6 7 8' 'cpu1 10 20 30 40 50 60 70 80' 'cpu2 100 0 0 100 0 0 0 0' >"$tmp/stat"
expect "set_ticks: the listed CPUs" "$(t2_set_ticks 0,2 "$tmp/stat")" "127 236"
expect "set_ticks: no CPU" "$(t2_set_ticks 5 "$tmp/stat")" "0 0"
expect "runq_ns: this shell waits a whole number of ns" "$(t2_runq_ns $$ | grep -cE '^[0-9]+$')" 1
expect "runq_ns: a pid that is gone" "$(t2_runq_ns 999999999)" ""
# t2_lease: the floor of a 66s window is 6 renewals; Logic's errors fail it.
f0=$fails
(
  . scripts/loadgen.sh
  t2_check() { echo "$1 $2"; }
  g='{"gw-0": {"lease_live": 6, "lease_missing": 0, "lease_error": 0}}'
  expect "lease: 6 renewals in 66s" "$(t2_lease p "$g" 66 '{"lease_error": 0}')" "p_lease true"
  expect "lease: 5 renewals in 66s" "$(t2_lease p "${g/6/5}" 66 '{"lease_error": 0}')" "p_lease false"
  expect "lease: Logic's error" "$(t2_lease p "$g" 66 '{"lease_error": 1}')" "p_lease false"
  expect "lease: no gateways" "$(t2_lease p '{}' 66 '{"lease_error": 0}')" "p_lease false"
  [ "$fails" -eq "$f0" ]
) || fails=$((fails + 1))

# make test-tier2 shows the script's own exit code (make itself exits 2 on any failure).
out=$(GOIM_TEST_TIER= make -s test-tier2 SCENARIO=race 2>&1)
contains "make: shows the scenario's exit code" "$out" "test-tier2: race exited 2"

# t2_bool A && B prints A's result only; no check may use it that way.
found=$(grep -nE 't2_bool \[[^)]*\] *(&&|\|\|)' scripts/*.sh scripts/tier2/*.sh scripts/tier3/*.sh | grep -v '_test.sh:' | grep -v '^scripts/tier2/lib.sh:')
if [ -z "$found" ]; then ok "t2_bool: never followed by && or ||"; else bad "t2_bool: followed by && or ||: $found"; fi

[ "$fails" -eq 0 ] && echo "lib_test: all passed" || { echo "lib_test: $fails failed"; exit 1; }
