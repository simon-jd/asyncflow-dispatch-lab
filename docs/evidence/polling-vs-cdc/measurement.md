# First dispatch measurement

Latency is the difference between two server commit timestamps in Unix
microseconds. Both databases and the Go process run on one Linux host.

* PostgreSQL records the start with `track_commit_timestamp=on`. After
  writers stop, read `pg_xact_commit_timestamp(xmin)` for each row of
  `changes`. The table is append-only so the row version still belongs
  to the inserting transaction.
* MySQL records the end in the binary log. Collect the IDs inserted into
  `dispatch.instances` by each row-based transaction, then assign the GTID
  event's `immediate_commit_timestamp` only on its XID commit event. Rows in
  one batch share a timestamp. Replaying an existing primary key with a
  no-op update leaves the original time intact.
* Each stack starts with empty tables. Once writes finish, rotate the log
  with `FLUSH BINARY LOGS` and verify checksums on all closed files. The
  disposable MySQL user has `RELOAD` for this operation. Compare the exact
  ID set with the MySQL primary keys and join to all PostgreSQL rows.
  Keep undispatched changes with no latency sample. Fail on a missing
  timestamp, a repeated insert, an orphan instance, a negative interval
  or a mismatch between the log and the sink.

These timestamps mark the database commit events. They exclude any later
wait for the client to receive the MySQL acknowledgement. The reader assumes
a fresh local data directory and no concurrent writers during reconciliation.

## Functional check

Run `scripts/with-stack --cdc scripts/selfcheck` as described in the
[README](../../../README.md). The check pauses for 250 ms before each
COMMIT. It requires each recorded timestamp to fall within the host's
corresponding COMMIT call. Only the second pause should contribute to
dispatch latency. The interval must cover that pause and fit within the
outer bounds of the two calls. The check also replays the insert and
leaves a second change undispatched.

On 2026-12-12 the first integration check failed checksum validation on the
active file's format description event. Rotating the log before parsing
resolved it. The next check passed both the database assertions and the
Connect plugin check. No benchmark results were collected.

The check used Linux 7.0.0-48-generic, efficiency cores 24–31, CPU shares
128 per container, Go 1.26.10, PostgreSQL 16.15, MySQL 8.0.46,
Kafka 4.1.2 and Debezium Connect 3.0.8.Final.
