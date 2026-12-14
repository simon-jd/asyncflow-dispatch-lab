# When is CDC worth running?

**Five-second polling worked at 1 and 10 changes/s** with a snapshot
boundary to prevent skips. One-second polling met the same goal at all
five rates. CDC helped when transactions committed out of order and
during a burst. No steady rate showed a CPU advantage for CDC.

## Which rates met a five-second p99 target?

Each cell shows the **worst of three p99s** in seconds from [source commit
to first dispatch](measurement.md). All three paths delivered every ID.
The last column selects the cheapest eligible poller by median CPU seconds
per 1,000 dispatches. Adaptive polling missed the target at every rate.
The 180-second poll was a separate reference.

| Changes/s | 5 s poll (B) | 1 s poll (C) | CDC (E) | Poller and cost |
| ---: | ---: | ---: | ---: | ---: |
| 0.1 | 5.006 | 1.001 | 5.314 | C · 97.165 |
| 1 | 4.986 | 1.017 | 5.523 | B · 9.214 |
| 10 | 4.972 | 1.007 | 5.600 | B · 1.899 |
| 100 | 5.080 | 1.090 | 5.653 | C · 0.577 |
| 1,000 | 5.123 | 1.130 | 1.488 | C · 0.468 |

**Only 1,000/s allowed a cost comparison.** Median CPU seconds per
1,000 dispatches were 0.468 for C and 0.732 for E, including both
databases, the dispatcher and, for E, Kafka and Connect. C won rounds
1 and 2. E won round 3. Neither path met p99 ≤1 s at any steady rate.
The [rate chart](tables/rates.svg) shows no crossover.

**Only 0.1/s met the [latency similarity rule](protocol.md#decisions).**
B and E differed by 340 ms in median trial p50 and 303 ms in p99. Each
trial had only 30 rows, so p99 was the maximum. At 1, 10 and 100/s,
E's p99 exceeded B's by 557–622 ms, over the 500 ms tolerance. At
1,000/s E was faster (1.430 vs 5.073 s). A full 512-record batch can
flush before the five-second tick.

## When an older transaction stays open

At 100/s with every tenth insert held for 1–5 s, [ID-only polling](order.md)
every five seconds missed 1,799 of 30,000 IDs each round. Waiting for
the snapshot boundary left zero missing. The median paired p99 increase
was **4.986 s**, versus 1.272 ms without the holds. The median paired
CPU change was −0.387 seconds per 1,000 deliveries with holds. ID-only
percentiles exclude missed rows.

CDC also delivered every ID. Of 90,000 changes per path, 8,938 took
over five seconds with E, 83,908 with B and 72,391 with C. Even E's
median p99 reached 5.567 s.

## Other diagnostics and limits

* **Burst at 5,000/s for 30 s.** Median p99 was 0.707 s for E and
  1.012 s for C. Yet 540 CDC deliveries took over five seconds across
  three rounds, compared with zero for C.
* **Dispatcher down for 60 s.** From restart request to delivery of all
  earlier commits, median catch-up was 1.528 s for C and 1.617 s for E.
  A separate 600 s connector stop saw 19,470,040 bytes of sampled WAL
  retention at peak and 4.226 s median catch-up.

[All 183 trials](tables/results.md) finished without failure or timeout.
All 22,949 missing IDs at audit came from ID-only polls. The matrix covered
[one host](running.md), append-only writes and one Kafka partition.
The optional notification path was omitted. Idle warm-up affects adaptive
poll timing. The [CSV](tables/trials.csv) reports sampled peaks and
separates poll calls from instrumentation. No dispatch fell past the CPU
cutoff. Diagnostics do not extend the steady-rate comparison.
