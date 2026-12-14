# Week 7: quiet merchants next to a noisy one, with admission sized to the instance

`LABEL=week7-sized ./bench/noisy.sh` on build 5c5dd8d, on a 4-vCPU cloud VM with payflow,
Postgres, Redpanda and k6 on the same host, the same kind of machine as
[week7-noisy.md](week7-noisy.md). payflow ran with its new shipped limits: a per-merchant API rate
limit of 50 requests a second with bursts of 50, a saga cap of 16 in-flight orders per merchant (a
sixteenth of 256), and 128 calls in flight per provider. globex and initech sent 20 orders a
second each in every variant; in `noisy` and `slow`, acme also offered 1,000 a second, twenty
times its rate limit, paying through the secondary provider, which in `slow` answered 2 s late
while the load ran. Each variant ran 5 times for 30 s, interleaved, after a warm-up.

```
week7-sized at 5c5dd8db4b, started 2026-12-14T03:23:02Z
Intel(R) Xeon(R) Processor @ 2.30GHz, 4 cores, 15.7 GiB
quiet {'globex': 20, 'initech': 20}, noisy {'acme': 1000}, 5 runs of 30s, slow provider +2000 ms

variant  merchant  created  429s     completed  saga p50       saga p99       saga max
solo     globex    3,003    0        3,003      19.2 ms ±32%   39.4 ms ±46%   44.0 ms ±118%
solo     initech   3,005    0        3,005      19.3 ms ±31%   39.0 ms ±44%   46.9 ms ±75%
noisy    acme      7,743    142,262  7,743      29.6 ms ±39%   366 ms ±116%   433 ms ±95%
noisy    globex    3,004    0        3,004      30.9 ms ±38%   122 ms ±153%   189 ms ±118%
noisy    initech   3,003    0        3,003      31.3 ms ±39%   125 ms ±151%   199 ms ±142%
slow     acme      7,744    142,261  7,744      18,970 ms ±9%  34,393 ms ±8%  34,582 ms ±8%
slow     globex    3,002    0        3,002      24.7 ms ±31%   63.1 ms ±121%  142 ms ±117%
slow     initech   3,004    0        3,004      24.8 ms ±32%   57.2 ms ±130%  140 ms ±125%

bound: quiet saga p99 <= 2 x solo + 100 ms
  noisy  globex     122 ms vs solo 39.4 ms (x3.09), limit 179 ms: ok
  noisy  initech    125 ms vs solo 39.0 ms (x3.2), limit 178 ms: ok
  slow   globex     63.1 ms vs solo 39.4 ms (x1.6), limit 179 ms: ok
  slow   initech    57.2 ms vs solo 39.0 ms (x1.47), limit 178 ms: ok
bound holds
```

## What changed since week7-noisy.md

| Limit | Before | Now | Why |
|---|---|---|---|
| Rate limit per merchant | 200/s, bursts of 400 | 50/s, bursts of 50 | 200/s is more than this VM completes (about 190 orders/s); 50 is about a quarter, so one merchant at its limit leaves room for the others |
| Saga cap per merchant | 192 (three quarters of 256) | 16 (a sixteenth) | bounds how much of the CPU one merchant's admitted orders and bursts take at once |
| A refusal | error body through Jackson, counter looked up per refusal | prepared bytes with a fixed length, counter cached | refusals outnumber admitted requests 18 to 1 here |

## What it shows

- **The bound holds on the medians.** Next to acme, the quiet merchants' saga p99 is 122-125 ms
  against a limit of 178-179 ms (2 x solo p99 + 100 ms), down from 2.1-2.2 s before. With acme's
  provider slow it is 57-63 ms, down from 0.87-0.89 s. Every quiet order completed and no request
  failed.
- **Not every run is inside it.** The quiet p99 in the five `noisy` runs was 98, 103-110,
  121-125, 180-185 and 285 ms, so two of the five runs were over the limit taken alone. The
  bound is written on the median, and the spread (±150%) is the shared VM: the solo p99 itself
  ranged from 24 to 43 ms between runs.
- **acme gets exactly its share.** It created 1,549 orders a run (the burst of 50 plus 50 a
  second for 30 s) and was refused about 28,450 times a run. Its own saga p99 was 366 ms next to
  the quiet merchants.
- **The cost of the cap is acme's own.** With its provider 2 s late, each acme order spends about
  4 s in authorize and capture, so 16 in flight complete about 4 a second against 50 admitted, and
  acme's p99 grows to 34 s while its backlog drains. The quiet merchants do not see it. An
  instance that serves one merchant, or a merchant whose provider is slow, wants
  `payflow.saga.merchant-max-in-flight` raised.

## Diagnostic runs

One run each, 20 s, same machine and build 5c5dd8d's code with the limits overridden; quiet
merchants' saga p99:

| Limits | Solo | Noisy | Slow |
|---|---|---|---|
| 50/s, burst 100, cap 16 | 53 ms | 182-197 ms | 91-92 ms |
| 50/s, burst 100, cap 192 | 44-45 ms | 439-454 ms | 244-284 ms |
| 50/s, burst 50, cap 64 | 44-51 ms | 301-343 ms | 235-245 ms |
| 50/s, burst 50, cap 32 | 45-47 ms | 219-229 ms | 133-148 ms |
| 50/s, burst 50, cap 32, acme at 50/s with no refusals | 38-40 ms | 73-74 ms | - |

The rate limit alone is not enough: with the cap at 192 the quiet p99 is still 2-3 times over.
With acme offering exactly its limit and nothing refused, a cap of 32 already gives 73 ms. So what
remains is the refusal flood, about 950 a second, competing for the same 4 vCPUs. A smaller cap
keeps acme's admitted work from adding to it.

## What a refusal costs

Measured on the same VM by sending 1,000 requests a second for 20 s from a merchant whose bucket
was empty, and reading payflow's CPU time from `/proc` (idle background subtracted):

- a refusal costs about 160-190 µs of payflow's CPU: roughly 110 µs in user code and 60 µs in the
  kernel for the socket;
- a created order costs 2.6-4.4 ms of payflow's CPU, before counting Postgres and Redpanda;
- k6 itself used 0.43 of a core to send those 1,000 requests a second, twice what payflow spent
  refusing them. On this single host the load generator is part of the noise.

So a refusal is already 15-25 times cheaper than an order inside payflow. Writing the body from
prepared bytes instead of Jackson saved only a few percent (A/B over three rounds: 159-182 µs
against 171-189 µs). Turning off the HTTP server observation for the whole process saved about
10%. What remains is the HTTP exchange itself, which no filter can avoid, so the lever that
mattered was admitting less, not refusing more cheaply.
