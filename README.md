# AsyncFlow dispatch lab

When is change data capture worth running instead of polling PostgreSQL
every five seconds? This lab follows one append-only change from its source
commit to the first committed workflow instance in MySQL. The instance key
is the source change ID. No workflow execution is simulated.

The [findings](docs/evidence/polling-vs-cdc/findings.md) separate the
ordering check from the cost comparison. In the two-transaction check,
polling by ID skipped a late commit. Waiting for the snapshot boundary
and consuming the change stream both preserved it. The measured rate
range for choosing between those paths is pending.

## Check the measurement path

Use a local Linux Docker engine with Compose, Go 1.26, Bash, OpenSSL and curl.
Choose a writable scratch directory and a CPU list available to both Docker
and the current process. Ports 27400–27403 must be free on loopback.

```sh
go test ./...
export LAB_DATA="$(mktemp -d)"
export LAB_CPUS="$(awk '/Cpus_allowed_list/ {print $2}' /proc/self/status)"
scripts/with-stack --cdc scripts/selfcheck
```

The wrapper creates an isolated Compose project with fresh credentials and
bind mounts under `LAB_DATA`. It stops the project and removes its temporary
subdirectory when the command exits. The `--cdc` option adds a single KRaft
broker and Debezium Connect to PostgreSQL and MySQL. Use a trusted host since
the local Kafka and Connect ports are unauthenticated.

The self-check writes directly to both databases and checks that Connect
lists the PostgreSQL plugin. It does not run a connector or compare strategies.
See the [timestamp checks](docs/evidence/polling-vs-cdc/measurement.md)
for the clock, reconciliation and failure handling.

## Dispatch strategies

| Strategy | Trigger |
| --- | --- |
| A | Poll every 180 seconds |
| B | Poll every 5 seconds |
| C | Poll every second |
| D | Start at 1 second, halve on work and double on empty polls, bounded to 200 ms–30 seconds |
| E | Debezium and Kafka, flush every 5 seconds or on 512 input records |

All strategies use the same append-only table, indexes and idempotent
MySQL insert, with up to 512 IDs per statement. A–D support both an ID-only
watermark and a transaction-aware watermark. E merges repeated IDs within
each batch and acknowledges Kafka only after MySQL commits.

Run the [out-of-order commit checks](docs/evidence/polling-vs-cdc/order.md)
with the same `LAB_DATA` and `LAB_CPUS` settings as above.

```sh
scripts/check-order
```

To run a dispatcher inside a stack, build `./cmd/dispatch` and select one of
`-strategy B -watermark naive`, `-strategy B -watermark safe` (substitute A,
C or D as needed), or `-strategy E` (requires the CDC stack). It prints the
poll plan when applicable, then `READY` before starting the loop. Start
writers after that line. The first E invocation installs a streaming-only
connector on the empty source. Use `-strategy E -resume` to restart just
the consumer in the same stack. Polling cursors live in memory, so a fresh
poller replays eligible rows and the instance key absorbs duplicates.

Stop with SIGTERM or SIGINT. Shutdown does not force an extra poll or flush.
Allow the dispatcher to drain before stopping it for reconciliation.

## Workload trials

Read the [workload table and decision rules](docs/evidence/polling-vs-cdc/protocol.md)
before collecting data. The runner needs Python 3, GNU timeout, taskset,
a local cgroup v2 Docker host, readable process and cgroup counters, and
the same environment variables as the self-check.

```sh
evidence=docs/evidence/polling-vs-cdc
go build -o "$LAB_DATA/" ./cmd/dispatch ./cmd/trial
python3 -B "$evidence/test_matrix.py"
python3 "$evidence/matrix.py" list
python3 "$evidence/matrix.py" smoke reorder C.naive
python3 "$evidence/matrix.py" smoke reorder C.safe
python3 "$evidence/matrix.py" smoke consumer E
python3 "$evidence/matrix.py" smoke connector E
```

Smoke mode uses a small input stream, abbreviated waits and an isolated
temporary directory. It checks behavior and discards successful output.
It never contributes observations to the matrix.

On an isolated host, reserve the CPUs in `LAB_CPUS` and run one listed
unit at a time in order. The first unit runs three separate stacks.

```sh
python3 "$evidence/matrix.py" run idle-1-1 "$LAB_DATA/results/idle-1-1"
```

Choose a new destination for each unit. Keep the same binaries and
resource allocation. Resume at the first unit without a completed manifest
after checking interruptions and host contention. See the
[run records](docs/evidence/polling-vs-cdc/running.md) for details.

## Rebuild the results

After all listed units have completed, collect the accepted directories
under `$LAB_DATA/results` by unit name. Keep invalid attempts elsewhere.
The analysis uses the Python 3.11+ standard library. Its tests generate
synthetic records in a temporary directory.

```sh
python3 -B "$evidence/test_analyze.py"
python3 -B "$evidence/analyze.py" "$LAB_DATA/results" "$evidence/tables"
```

The output includes a Markdown comparison, a chart of the sampled rates
and a CSV with one row per trial. See the [field notes](docs/evidence/polling-vs-cdc/running.md#reading-the-tables).
