# Collecting the trial records

Use [the build and run instructions](../../../README.md#workload-trials).
The [runner](matrix.py) lists 87 sequential units. A unit contains up to
three trials. Each trial runs [the driver](../../../cmd/trial) with a
separate [dispatcher](../../../cmd/dispatch). Only the trial driver,
dispatcher and four local services participate. The machine controlling
the experiment must exclude concurrent heavy work.

## Recorded trials

The [trial summary](tables/trials.csv) covers all 61 workload and strategy
combinations, each with three rounds, collected on December 12–14, 2026
(UTC). All 87 measurement windows ran on revision `51b7b19` with Linux
7.0.0-48-generic, Go 1.26.10 and logical CPUs 0–7 and 16–23. Each service
used the same image across all its trials. Window records showed no
overlap or interruption.

All 183 trials completed without an execution failure or timeout.
Completion describes the trial process. At reconciliation, 12,166,381 of
12,189,330 source changes had a committed instance. The 22,949 missing
IDs were all in ID-only polling trials. None of the recorded instances
committed after CPU collection ended.

The CSV preserves the initial query plans, including embedded newlines.
Read it with a CSV parser. The [analysis script](analyze.py) builds it
from the manifests, per-trial summaries and compressed timestamp rows
described below. The full row files and stack logs stay local.

## Outputs

* `manifest.json` contains the revision, ordered variants, round, exit
  codes and status. It is replaced atomically before and after each trial.
  A run command exits with code 1 if any trial failed or timed out. It
  still runs the remaining variants. Preserve every completed outcome,
  even if it has no summary. Exit codes 124 and 137 count as timeouts.
  Other nonzero exits and missing or unreadable summaries count as
  failures. Keep partial files and never overwrite an attempt directory.
* Per variant, `trial.json` records the plan, CPU allocation, kernel and
  images, window bounds, writer counts and delays, fault transitions,
  PostgreSQL counters, CPU deltas, memory and backlog observations, and
  reconciliation. Timestamps are Unix microseconds. Durations ending in
  US are microseconds. Only the normalized CPU cost uses seconds.
  `rows.csv.gz` contains change ID and both commit times. A blank final
  field means no committed instance. Stack logs and failed diagnostic
  records may contain host-specific details. Keep them local.
* Timeout limits inside the stack are 600 s normally, 1,350 s for A and
  1,080 s for the connector outage. Initial setup inside the driver has
  a 120 s limit, each fault transition 30 s and database audit 60 s.
  A killed command may only have a manifest entry and a stack log. An
  absent audit or partial resource series cannot qualify for selection.
* Retain interrupted or contaminated attempts separately. Check the
  exclusive window record before accepting a unit. Repeat an invalid
  unit in a new directory. If execution stops without a window record,
  check the manifest and exit logs before resuming. An ordinary trial
  failure, timeout or missed dispatch is a result, never a reason to
  replace a trial.

## Accounting details

All containers use the same cpuset and CPU shares of 128. The driver is
bound with taskset and the dispatcher inherits that affinity. The target
allocation is logical CPUs 0–7 (four performance cores with SMT) and 16–23
(eight efficiency cores) on a Core i9-13900K. No cores within that set are
reserved for an individual service. Record the actual platform and CPU
allocation with the final results.

Container CPU is cgroup v2 cpu.stat usage_usec. Dispatcher CPU is user
plus system ticks from procfs converted with CLK_TCK. Use the final wait
status for a process stopped during the window. Small deltas have limited
tick resolution. Sampling and fault transitions share a control loop.
Sampling can pause during a transition, with an extra sample just before
the restart request. The open-loop writers continue independently.
The stop and restart confirmations for the dispatcher are process exit
and READY, respectively. READY can precede Kafka group assignment.
Reconciliation measures recovery from the restart **request**.

PostgreSQL statement calls include instrumentation and utility statements.
Poll counts match the two ordered source SELECTs. Their returned rows
can include replayed keys. Index entries read are the sum of idx_tup_read
across the two changes indexes on the fresh stack. Sequential tuples are
seq_tup_read. Neither counter measures pages or physical disk I/O.

## Reading the tables

Run [the analysis](../../../README.md#rebuild-the-results) on the accepted
unit directories. The script reads each manifest in matrix order. It
requires all outcomes, including failures and timeouts. Keep raw rows and
logs with the original manifests. Publish the following summaries.

* `trials.csv` keeps unit, revision, trial identity, status, exit code,
  environment, initial plan, window bounds, offered and observed writes,
  fault transitions, audit counts, PostgreSQL counters, CPU by service and
  sampled peaks. Empty cells mean unavailable or inapplicable. A failed
  trial can have a partial audit. Only successful trials enter comparisons.
  `AfterEnd` counts delivered IDs whose first instance timestamp is later
  than the end of CPU collection, using the compressed row file.
* `results.md` shows unpooled rounds and the selection at both thresholds.
  Costs use the total CPU seconds consumed per 1,000 delivered IDs.
  Divide each service's CPUUS by 1,000,000 for seconds. DispatchCPUUS sums
  the Go dispatcher, Kafka and Connect where present. PeakDispatchBytes
  measures sampled memory. PeakSlotBytes measures WAL retained at the
  replication slot and PeakGroupLag counts Kafka offsets.
* `rates.svg` shows the winner or eligibility at each sampled rate. Only
  adjacent samples with opposing cost winners bracket a change. The chart
  leaves gaps in eligibility out of crossover claims.
