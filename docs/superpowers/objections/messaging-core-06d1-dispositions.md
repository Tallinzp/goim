# Plan 6d1 review: dispositions

Date: 2026-12-15. Objections: `messaging-core-06d1.md` (0 critical, 4 important, 6 minor).
Plan: `plans/2026-12-15-messaging-core-06d1-measurement.md` (dcd2633).
The user decided each objection. All 10 take the recommended option.

| Id | Decision | Plan change to apply |
|---|---|---|
| O1 | Benchmark and record. The command monitor stays on. | Add a `Send` benchmark with and without the monitor. Record the cost in the Execution Notes. 6d2 labels its msg per-core figure with it. |
| O2 | Accept. | The write-conflict holder commits only after the retry log shows the first `write_conflict`, with a 10 s cap. No fixed 300 ms window. |
| O3 | Accept. | The summary keeps counters whose delta is 0. Add a fixture check for it. |
| O4 | Re-read PIDs on every tick. | The sampler reads the PID files on each tick. Add a check that CPU stays right after a process restart. |
| O5 | Accept. | Opcounter rates divide by the covered seconds. The summary reports `covered_s`. |
| O6 | Accept. | Add `STACK_SAMPLE_CPUS` (taskset for the sampler). Record the sampler's own CPU on each tick. |
| O7 | Accept. | `stack_sample_stop` returns 1 if the loop had already ended. The summary adds `max_gap_s`. |
| O8 | Accept. | The full summary is a separate artifact file. `result.json` gets a smaller summary. |
| O9 | Accept. | The 11000 run takes the test's own exit code (pipefail or `PIPESTATUS`). The log goes to a named path. Record the conditions (2 cores, `-race`, 1-member sets, chunks on one shard). The roadmap says "not seen in 20 dev-box runs", not settled. |
| O10 | Write the formula and fix the fixture. | The plan states the `busy_cores` formula. The cpu-set fixture matches it, scaled by the clock tick rate. |
