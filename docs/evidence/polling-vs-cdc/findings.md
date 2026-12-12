# When is CDC worth running?

**Rate comparison pending.** A shorter poll interval alone cannot make
a cursor ordered by change ID safe. In the [two-writer check](order.md)
the second insert committed first. Polling advanced past the first ID and
missed it on later reads. A snapshot boundary held back both rows until
the first transaction closed. CDC delivered each row in commit order.

| Question | Measured answer |
| --- | --- |
| At which rates do five-second safe polling and CDC have comparable p50 and p99? | Pending |
| What does the snapshot boundary cost in latency and CPU at each cadence? | Pending |
| Where does CDC use less CPU at p99 ≤5 s or ≤1 s with no missing IDs? | Pending |
| What happens under bursts, reordered commits and restarts? | Pending |

## Comparison

The [protocol](protocol.md) fixes the arrival streams, order and decision
rules. Measure from PostgreSQL commit to the first committed MySQL
instance [using both server logs](measurement.md). Compare safe polling
every five seconds, every second or on an adaptive schedule with one
Debezium connector and one Kafka partition. CDC flushes on a five-second
tick or 512 records. The 180-second poll is a separate reference.
All paths maintain the same indexes. Each trial starts on an empty stack.

For each target, require all three rounds to meet p99 and deliver every
ID. Among eligible pollers select the lowest median CPU cost per 1,000
instances. A cost win requires both a lower median and at least two
matched wins. If only one side qualifies, report feasibility. Separately,
compare five-second polling and CDC using a 500 ms tolerance on each
median trial percentile. The [analysis](analyze.py) keeps failures and
timeouts and reports paired safe-minus-ID-only differences.

## Environment and limits

The prepared host uses Linux 7.0.0-48-generic on a Core i9-13900K, Go
1.26.10, PostgreSQL 16.15, MySQL 8.0.46, Kafka 4.1.2 and Debezium Connect
3.0.8.Final. The planned allocation shares logical CPUs 0–7 (four
performance cores with SMT) and 16–23 (eight efficiency cores) across
the driver, dispatcher and services. Each container has 128 CPU shares.
Actual allocations and image IDs are pending in the [trial records](running.md).

The planned matrix is unchanged. The optional notification path is out
of scope. Results apply to append-only changes on one host. The sparse
load schedules only 30 changes per trial. After an idle warm-up the
adaptive poller's first wait depends on its phase. Long transactions
can hold back the snapshot boundary. PollCalls counts polls, while Calls
also includes instrumentation. CPU measurement ends before shutdown.
The final reconciliation includes in-flight commits and will report any
past the CPU cutoff. Backlog and memory peaks are sampled.
