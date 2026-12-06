# Week 6: before and after

`bench/run.sh` at 50, 100, 200 and 400 orders/s, five interleaved runs of 30 s per rate after a
30 s warm-up at 100/s, on one 4-vCPU cloud VM (Xeon @ 2.30GHz, 15.7 GiB) with Postgres 17.10,
Redpanda v25.2.9, Temurin 25.0.5.1 and k6 v1.4.2 on the same host, `synchronous_commit` on.

- **before**: 9741d66, the last commit before week 6's changes to the service
  ([week6-before.json](week6-before.json)).
- **after**: 358381e, with the merged claim and transition, tenders read with the claim, the
  batched inbox and the daily outbox partitions ([week6-after.json](week6-after.json)).

Both ran back to back on the same machine with the same `bench/` scripts and settings, so
`compare.py` lists no environment differences. Idle polling was 51.7 and 54.3 commits/s and is
subtracted from each.

## Commits, throughput and saga p99

| Offered load | Commits per order | Throughput | Saga p99 |
|---|---|---|---|
| 50/s | 15.6 → 10.4 (-33.3%, better) | 50.0 → 50.0/s | 37.9 → 34.4 ms (noise) |
| 100/s | 14.7 → 8.60 (-41.5%, better) | 99.9 → 99.9/s | 67.9 → 64.4 ms (noise) |
| 200/s | 13.5 → 6.76 (-50.0%, better) | 199 → 199/s | 473 → 611 ms (noise) |
| 400/s | 13.2 → 6.15 (-53.3%, better) | 238 → 232/s (noise) | 20.4 → 21.8 s (noise) |

Medians of five runs. "Better" means the two builds' min-max ranges do not overlap; every commit
count clears that bar, and no throughput or latency change does.

- Commits per order fall by a third at 50/s and by half from 200/s up. The saving grows with load
  because the batched inbox writes one statement per polled batch, and batches grow when more
  events are waiting.
- At 50/s the drop is 33.3%, a hair under a third of this run's 15.6; against the committed
  baseline's 15.8 it is 34%.
- Throughput and latency did not move. The ceiling is still 200-250 orders/s and saga p99 at
  400/s is still about 20 s of queueing.

## Why the ceiling did not move

A diagnostic run of the after build at 400/s, sampling `top` and `pg_stat_activity` once a
second for 20 s at saturation:

- The host had 4.6% CPU idle on average. payflow used about 1.5 cores, Docker's userland port
  proxy (forwarding the Postgres and Kafka ports) about 0.45, then Postgres backends, k6 and
  Redpanda.
- Of 820 backend samples, 583 were waiting on the client (`ClientRead`, mostly `idle in
  transaction`), 124 were running, 93 were waiting on `WALWrite` and 13 on `WalSync`.

On this machine the limit is CPU shared by every process on the host, not WAL writes. Halving
the commits freed Postgres time that nothing else could use. A host where Postgres is the
constraint (a slower disk, or Postgres on its own machine) is where the commit saving shows up
as throughput.

## Full comparison

```
rate   metric         before median [range]      after median [range]       change  verdict
50/s   orders/s       50.0 [50.0-50.0]           50.0 [50.0-50.0]           +0.0%   noise
50/s   api p50        4.70 ms [4.10-6.00]        5.00 ms [4.40-6.00]        +6.4%   noise
50/s   api p99        11.2 ms [9.30-11.4]        9.90 ms [8.90-448]         -11.6%  noise
50/s   saga p50       18.2 ms [16.6-23.3]        19.5 ms [16.8-22.8]        +7.1%   noise
50/s   saga p99       37.9 ms [34.0-42.7]        34.4 ms [29.0-251]         -9.2%   noise
50/s   commits/order  15.6 [15.5-15.9]           10.4 [10.3-10.8]           -33.3%  better
100/s  orders/s       99.9 [99.9-100]            99.9 [99.9-100]            +0.0%   noise
100/s  api p50        7.50 ms [5.90-8.10]        6.10 ms [5.50-7.80]        -18.7%  noise
100/s  api p99        19.7 ms [14.2-28.1]        18.3 ms [14.4-21.6]        -7.1%   noise
100/s  saga p50       29.5 ms [24.9-32.3]        25.6 ms [22.4-33.4]        -13.2%  noise
100/s  saga p99       67.9 ms [50.6-102]         64.4 ms [49.9-78.7]        -5.2%   noise
100/s  commits/order  14.7 [14.2-14.8]           8.60 [7.97-8.73]           -41.5%  better
200/s  orders/s       199 [189-200]              199 [199-200]              -0.1%   noise
200/s  api p50        40.0 ms [28.5-187]         27.3 ms [16.2-46.0]        -31.8%  noise
200/s  api p99        152 ms [86.9-884]          179 ms [79.9-222]          +17.8%  noise
200/s  saga p50       162 ms [120-1,097]         128 ms [68.1-214]          -21.1%  noise
200/s  saga p99       473 ms [293-2,634]         611 ms [297-641]           +29.3%  noise
200/s  commits/order  13.5 [12.8-13.8]           6.76 [6.51-7.08]           -50.0%  better
400/s  orders/s       238 [225-250]              232 [226-252]              -2.6%   noise
400/s  api p50        184 ms [165-218]           221 ms [183-235]           +19.9%  noise
400/s  api p99        1,043 ms [888-1,274]       999 ms [800-1,162]         -4.3%   noise
400/s  saga p50       14,899 ms [11,662-17,723]  15,689 ms [10,798-17,683]  +5.3%   noise
400/s  saga p99       20,364 ms [18,005-23,324]  21,789 ms [17,535-22,953]  +7.0%   noise
400/s  commits/order  13.2 [13.1-13.2]           6.15 [6.12-6.20]           -53.3%  better
```
