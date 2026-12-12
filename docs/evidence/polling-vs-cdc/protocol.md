# Polling vs CDC | decision rules and workload table

Freeze these rules before collecting results. The unit of work is one
append-only PostgreSQL transaction creating one change. The outcome is the
first committed instance with that ID. See [measurement](measurement.md)
for timestamp extraction and [order](order.md) for the correctness check.

## Matrix

Use B, C and D with **both** naive and safe cursors, plus E, in every
"all" row. Add A with both cursors at 1 and 100/s only. No other tuning.
Run three rounds per cell (61 cells, 183 trials). Each trial has its own
fresh stack and dispatcher. Only E needs Kafka and Connect.

| Load key | Scheduled changes/s | Arrival interval from start | Variants | Special action |
| --- | ---: | --- | --- | --- |
| idle | 0.1 | 0–300 s | all | None |
| r1 | 1 | 0–300 s | all + A | A uses 0–900 s |
| r10 | 10 | 0–300 s | all | None |
| r100 | 100 | 0–300 s | all + A | A uses 0–900 s |
| r1000 | 1,000 | 0–300 s | all | None |
| burst | 5,000 | 60–90 s | all | No other arrivals in 300 s |
| reorder | 100 | 0–300 s | all | Hold every tenth insert before commit, cycling 1–5 s |
| consumer | 100 | 0–300 s | all | Stop dispatcher at 60 s, leave down 60 s |
| connector | 100 | 0–780 s | E | Stop Debezium at 60 s, leave down 600 s |

The order within each load is B.safe, E, C.safe / B.naive, C.naive /
D.naive, D.safe, then A.naive / A.safe where applicable. Reverse the
whole sequence on alternating rounds. Start reversed for odd zero-based
load indices. Slashes separate measurement units. The connector trial
runs alone. Finish a load's three rounds before the next load. The same
round uses the same arrival stream across variants. Start each request at
an absolute deadline, one deterministic uniform draw per rate interval
(Go PCG with seeds 20261212 and round 1–3). This avoids locking sparse
arrivals to a particular poll phase. Use 64 preconnected source writers
and a queue sized for the entire stream. Never pace arrivals on completions.
Record queue-to-start lateness relative to the deadline. Fail a trial if
p99 start lateness exceeds 100 ms, the maximum exceeds 1 s, a write fails,
a write remains outstanding 10 s past the arrival horizon, or committed
source count differs from scheduled. Keep failures in the results.

All paths start on empty tables. After READY, allow 15 s idle for startup,
group assignment and connection settling. No warm-up changes. Continue
normal dispatch through a fixed 35 s drain after the horizon (185 s for A
to cover its cadence). Include this drain in CPU costs. There is no final
forced poll, offset commit or queue flush. Stop the dispatcher and then
reconcile. Keep the actual window bounds and startup plan for each trial.
A's longer window and distinct drain fraction make it a historical baseline
only. Compare costs among the equal-window strategies.

## Faults and resource accounting

* Stop the dispatcher with SIGTERM and restart a new process. Polling
  replays from the beginning, E resumes its group without resetting Connect.
  Stop only the connector via the Connect stop API, verify STOPPED and an
  inactive slot, then resume it. Keep the worker JVM and broker running.
  Start the outage clock once stopped. Writers continue throughout.
  Verify recovery and record request and confirmation times. Catch-up is
  time from requesting restart to the last first dispatch of **all** source
  commits up through that request (floor at zero). This includes startup
  and excludes later arrivals. If any such key is missing, report censored.
* Pin all containers, the Go dispatcher and the generator to the same
  isolated CPU list. Keep the same shares, database settings, indexes and
  512-row sink limit. Record kernel, CPU list and image IDs. No comparison
  with other CPU allocations. Take cgroup v2 usage deltas for PostgreSQL,
  MySQL, Kafka and Connect. Read dispatcher process CPU from Linux process
  accounting, accumulating both process lifetimes on restart. Exclude the
  driver, generation, stack startup, teardown and offline audit. Include
  server work induced by instrumentation. Sample container memory.current
  (includes cache) and dispatcher RSS every 5 s. Report the maximum sampled
  simultaneous dispatch sum, not a heap or exact peak.
* Reset pg_stat_statements before the window. Report database statement
  calls, polling SELECT calls and rows, and changes-table index entries
  read and sequential tuples read from PostgreSQL statistics before audit.
  For E sample slot retention (current WAL position minus restart_lsn)
  and partition lag (end offset minus committed next offset, zero base
  before first acknowledgement) every 5 s. These sampled maxima can miss
  short spikes. Offset reads are separate and may span new arrivals.
* Total CPU seconds per 1,000 = 1,000 × (PostgreSQL + MySQL + dispatcher
  + Kafka + Connect CPU seconds) / distinct committed instances. Also
  report source and dispatch-side costs separately. Dispatch side means
  the Go process plus Kafka and Connect where present. Zero instances
  makes normalized cost undefined. No idle subtraction.

## Decisions

1. Compute nearest-rank p50 and p99 in microseconds over dispatched IDs
   per trial. Count late (>1 s and >5 s separately) and missing (no
   instance at cutoff) separately. Missing is not proof of permanent loss.
   Keep failed and timed-out trials, including incomplete audits, with an
   explicit status. Missing observations or metrics are never zeros.
   Externally interrupted or overlapping units are invalid. Keep their
   attempt record and repeat the unit. Do not retry a poor or failed
   measured result to improve it.
2. For each steady rate including idle and each p99 target (≤5 s and
   ≤1 s), require all three valid trials to succeed, meet the target and
   have zero missing IDs. Exclude naive cursors from recommendations even
   on lucky runs because they failed the independent ordering check.
   Compare the eligible safe polling configuration with the lowest median
   normalized total CPU against eligible E. Break exact polling ties in
   B, C, D order. A is excluded from selection. If only one side qualifies,
   report feasibility only. If neither qualifies, say so.
3. Where both qualify, call CDC cheaper only if its median cost is lower
   and it wins at least two of the three matched rounds against the selected
   poller. Apply the symmetric rule to polling. Otherwise report mixed or
   tied. Show the sampled winning rates and adjacent rate brackets for
   changes of winner. Do not interpolate through infeasible rates or assert
   a monotone crossover. Show individual rounds alongside medians.
4. Separately call five-second safe polling and E latency comparable at
   a steady rate if all trials succeed without loss and the absolute gaps
   between their median trial p50s **and** median trial p99s are each
   ≤500 ms (10% of a five-second window). Flag the small idle sample.
   For each poll cadence show safe minus naive latency and CPU alongside
   the missing counts. Latency on surviving rows can favor a lossy cursor.
   Burst, reordering and outage rows are diagnostics only. Stop after
   this table even if CDC never wins.
