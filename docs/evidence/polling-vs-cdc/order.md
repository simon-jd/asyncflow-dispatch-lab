# Out-of-order commit checks

The ID-only poll missed the smaller ID. The snapshot-bounded poll waited
for the open writer, then dispatched both changes. CDC dispatched the
larger ID while the first writer was still open and later delivered the
smaller ID. These are functional checks on two changes, with no rate or
latency estimates.

## Reproduce

Run `scripts/check-order` from the repository root with the environment
in the [README](../../../README.md). Each case starts a fresh stack.
The [polling test](../../../internal/lab/order_test.go) and
[CDC test](../../../internal/lab/cdc_integration_test.go) use the same
transaction sequence.

1. Insert ID 1 and hold its transaction open.
2. Commit ID 2 on a second connection. Run one poll or wait for Kafka
   offset 0 to be acknowledged and verify that MySQL contains ID 2.
3. Commit ID 1. Run two further polls or wait for offset 1. Reconcile
   PostgreSQL, the MySQL instance keys and the closed binary logs.

| Path | IDs dispatched before ID 1 commits | Additional IDs after commit | Final missing IDs |
| --- | --- | --- | --- |
| ID-only | 2 | None | 1 |
| Snapshot-bounded | None | 1, 2 | None |
| CDC | 2 | 1 | None |

## Index access and trade-offs

Both polls stream one ordered SELECT per tick. The read connection disables
sequential and bitmap scans so even the two-row check uses a B-tree range.
The dispatcher prints `EXPLAIN (COSTS OFF)` for the initial cursor on that
connection. Plans from the functional runs follow.

**ID-only** advances to the last dispatched change ID. Sequence allocation
does not order commits, so no later poll can recover ID 1 once it passes 2.

```text
Index Only Scan using changes_pkey on changes
  Index Cond: (change_id > '0'::bigint)
```

**Snapshot-bounded** stores the full transaction ID at insertion and orders
by (writer, change ID). The second key breaks ties within one transaction.
Only writers strictly below the current statement snapshot's xmin are
eligible. No still-running writer can later commit behind that boundary.
This assumes the lab's append-only writes use the provided
`pg_current_xact_id()` default. An unrelated long transaction can delay
dispatch. All paths pay for the extra source column and index.

```text
Index Only Scan using changes_by_writer on changes
  Index Cond: ((ROW(writer_xid, change_id) > ROW('0'::xid8, '0'::bigint)) AND (writer_xid < pg_snapshot_xmin(pg_current_snapshot())))
```

**CDC** uses pgoutput, a filtered publication and one Kafka partition.
The dispatcher starts fixed five-second windows when its loop begins.
A full batch leaves the next window boundary in place. The limit applies
to the merge queue, including duplicates, before deduplication. It does
not bound upstream lag or sink commit time. Offsets advance after each
successful batch, so a restart may replay an already committed insert.

## Dispatcher process smoke check

In a separate fresh stack, start E and insert 513 changes in one source
transaction to cross the batch limit. Stop the consumer after all 513
instances appear, insert one more change, and restart E with `-resume`.
The sink reached 514 keys. Stop E and start C with the safe watermark
from scratch. Adding one more change brought the sink to 515 keys despite
replaying the previous rows. This check exercised process startup and
idempotence without timing recovery.

Checked on 2026-12-12 with Linux 7.0.0-48-generic, efficiency cores 24–31,
128 CPU shares per container, Go 1.26.10, PostgreSQL 16.15, MySQL 8.0.46,
Kafka 4.1.2 and Debezium Connect 3.0.8.Final.
