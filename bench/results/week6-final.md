# Week 6: the full benchmark on the merged build

`bench/run.sh` at 50, 100, 200 and 400 orders/s, five interleaved runs of 30 s per rate after a
30 s warm-up at 100/s, the same settings as [baseline.json](baseline.json): one 4-vCPU cloud VM
(Xeon @ 2.10GHz, 15.7 GiB) with Postgres 17.10, Redpanda v25.2.9, Temurin 25.0.1 and k6 v1.4.2 on
the same host, `synchronous_commit` on.

- **merged**: aaba571, the end of week 6's service changes: the merged claim and transition,
  tenders read with the claim, the batched inbox and the daily outbox partitions
  ([week6-final.json](week6-final.json)).
- **baseline**: [baseline.json](baseline.json), 9741d66 measured on 1 December on another VM of
  the same type.
- **baseline, this host**: 9741d66 again, run straight after the merged build on the same VM
  with the same `bench/` scripts ([week6-final-base.json](week6-final-base.json)), to tell the
  build apart from the machine.

## Commits per order

| Offered load | baseline | baseline, this host | merged | change against either |
|---|---|---|---|---|
| 50/s | 15.8 | 15.7 | 10.4 | -34.3%, -33.9% |
| 100/s | 14.7 | 14.6 | 7.73 | -47.3%, -47.1% |
| 200/s | 13.2 | 13.1 | 6.00 | -54.4%, -54.1% |
| 400/s | 13.0 | 13.0 | 5.94 | -54.2%, -54.4% |

Medians of five runs, net of idle polling (52.7, 51.0 and 51.6 commits/s). The merged build's
range is clear of the baseline's at every rate, in both comparisons. An order now costs a third
fewer commits at 50/s and fewer than half as many from 200/s up, where the relay and the
consumer each pick up a full batch per poll.

## Against the committed baseline

`compare.py` against baseline.json calls the merged build worse on throughput above 100/s (201
to 170 orders/s at 400/s) and on most latencies. The same-host run shows that is the VM, not the
build: the baseline commit itself held only 174 orders/s at 400/s on this VM, and against it
every throughput and latency difference is noise. The two VMs report the same CPU model, but
this one ran a different kernel build and a different JDK update, and a shared cloud host also
varies with its neighbours. A comparison across machines measures the machines, which is why
`compare.py` lists the differences first.

## Errors under overload

The merged build's first run at 400/s, twice the ceiling, answered 30 of 11,784 requests with an
error, and dropped 217 arrivals when k6 ran out of virtual users. All 47 errors in the
application log, 6 of them during the warm-up, were the connection pool timing out after 5 s
with 40 connections busy and 150-320 requests queued behind them. The saga retried its share,
and every accepted order completed. The other four runs at 400/s, and every run of the baseline
commit, had no errors. That is the behaviour week 7 addresses: merchant rate limits and fair
shares so that overload is refused early rather than queued until the pool gives up.

## Same host: baseline commit against the merged build

| rate | metric | week6-final-base median [range] | week6-final median [range] | change | verdict |
|---|---|---|---|---|---|
| 50/s | orders/s | 50.0 [50.0-50.0] | 50.0 [50.0-50.0] | +0.0% | noise |
| 50/s | api p50 | 6.50 ms [5.80-6.90] | 6.20 ms [5.90-8.20] | -4.6% | noise |
| 50/s | api p99 | 14.9 ms [11.5-28.1] | 16.5 ms [12.2-40.3] | +10.7% | noise |
| 50/s | saga p50 | 24.6 ms [21.6-27.0] | 23.7 ms [22.4-32.1] | -3.7% | noise |
| 50/s | saga p99 | 48.1 ms [35.8-62.9] | 50.5 ms [39.7-100] | +5.0% | noise |
| 50/s | commits/order | 15.7 [15.4-15.8] | 10.4 [9.67-10.7] | -33.9% | better |
| 100/s | orders/s | 99.9 [99.8-99.9] | 99.9 [99.7-99.9] | +0.0% | noise |
| 100/s | api p50 | 8.80 ms [8.10-13.7] | 10.1 ms [8.10-21.5] | +14.8% | noise |
| 100/s | api p99 | 28.9 ms [22.0-46.3] | 36.8 ms [30.4-94.2] | +27.3% | noise |
| 100/s | saga p50 | 36.9 ms [33.1-50.6] | 37.8 ms [32.7-79.5] | +2.4% | noise |
| 100/s | saga p99 | 98.7 ms [69.0-131] | 113 ms [90.1-284] | +14.7% | noise |
| 100/s | commits/order | 14.6 [14.4-14.7] | 7.73 [7.17-8.28] | -47.1% | better |
| 200/s | orders/s | 178 [166-185] | 168 [147-189] | -5.9% | noise |
| 200/s | api p50 | 212 ms [189-250] | 270 ms [222-332] | +27.7% | noise |
| 200/s | api p99 | 941 ms [923-1,138] | 1,045 ms [827-1,178] | +11.1% | noise |
| 200/s | saga p50 | 2,729 ms [1,614-4,640] | 3,136 ms [1,445-7,684] | +14.9% | noise |
| 200/s | saga p99 | 4,740 ms [3,419-7,086] | 6,364 ms [2,558-11,290] | +34.3% | noise |
| 200/s | commits/order | 13.1 [13.0-13.1] | 6.00 [5.89-6.03] | -54.1% | better |
| 400/s | orders/s | 174 [169-185] | 170 [150-180] | -2.0% | noise |
| 400/s | api p50 | 320 ms [275-346] | 378 ms [324-726] | +17.9% | noise |
| 400/s | api p99 | 1,721 ms [1,455-1,754] | 1,742 ms [1,479-3,807] | +1.3% | noise |
| 400/s | saga p50 | 26,685 ms [23,632-27,254] | 27,184 ms [24,689-35,897] | +1.9% | noise |
| 400/s | saga p99 | 38,673 ms [34,539-40,366] | 39,768 ms [35,969-46,828] | +2.8% | noise |
| 400/s | commits/order | 13.0 [13.0-13.1] | 5.94 [5.91-6.01] | -54.4% | better |

## Committed baseline against the merged build

```
Environments differ:
  machine.os: 'Linux 6.18.44-fc-v1045 x86_64' -> 'Linux 6.18.44-fc-v1252 x86_64'
  versions.java: 'openjdk version "25.0.5.1" 2026-11-17 LTS' -> 'openjdk version "25.0.1" 2025-10-21 LTS'

rate   metric         baseline median [range]    week6-final median [range]  change   verdict
50/s   orders/s       50.0 [50.0-50.0]           50.0 [50.0-50.0]            +0.0%    noise
50/s   api p50        4.90 ms [4.80-5.00]        6.20 ms [5.90-8.20]         +26.5%   worse
50/s   api p99        12.6 ms [11.7-12.9]        16.5 ms [12.2-40.3]         +31.0%   noise
50/s   saga p50       18.8 ms [18.2-19.1]        23.7 ms [22.4-32.1]         +26.1%   worse
50/s   saga p99       38.8 ms [35.0-45.6]        50.5 ms [39.7-100]          +30.2%   noise
50/s   commits/order  15.8 [15.5-15.8]           10.4 [9.67-10.7]            -34.3%   better
100/s  orders/s       99.9 [99.9-100]            99.9 [99.7-99.9]            +0.0%    noise
100/s  api p50        6.60 ms [6.30-7.00]        10.1 ms [8.10-21.5]         +53.0%   worse
100/s  api p99        26.9 ms [21.3-31.4]        36.8 ms [30.4-94.2]         +36.8%   noise
100/s  saga p50       27.0 ms [25.8-28.7]        37.8 ms [32.7-79.5]         +40.0%   worse
100/s  saga p99       77.1 ms [70.7-94.3]        113 ms [90.1-284]           +46.8%   noise
100/s  commits/order  14.7 [14.7-14.7]           7.73 [7.17-8.28]            -47.3%   better
200/s  orders/s       197 [194-199]              168 [147-189]               -15.0%   worse
200/s  api p50        105 ms [66.1-148]          270 ms [222-332]            +158.5%  worse
200/s  api p99        378 ms [222-720]           1,045 ms [827-1,178]        +176.2%  worse
200/s  saga p50       486 ms [295-770]           3,136 ms [1,445-7,684]      +545.9%  worse
200/s  saga p99       945 ms [645-1,808]         6,364 ms [2,558-11,290]     +573.7%  worse
200/s  commits/order  13.2 [13.1-13.3]           6.00 [5.89-6.03]            -54.4%   better
400/s  orders/s       201 [194-203]              170 [150-180]               -15.0%   worse
400/s  api p50        253 ms [247-262]           378 ms [324-726]            +49.5%   worse
400/s  api p99        1,247 ms [1,234-1,382]     1,742 ms [1,479-3,807]      +39.7%   worse
400/s  saga p50       20,928 ms [20,555-21,780]  27,184 ms [24,689-35,897]   +29.9%   worse
400/s  saga p99       29,504 ms [28,916-31,712]  39,768 ms [35,969-46,828]   +34.8%   worse
400/s  commits/order  13.0 [12.9-13.0]           5.94 [5.91-6.01]            -54.2%   better
```
