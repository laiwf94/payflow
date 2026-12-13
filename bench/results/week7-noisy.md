# Week 7: quiet merchants next to a noisy one

`SAVE=bench/results/week7-noisy.json ./bench/noisy.sh` on build 4e0e19e, on a 4-vCPU cloud VM with
payflow, Postgres, Redpanda and k6 on the same host. payflow ran with its shipped limits: a
per-merchant API rate limit of 200 requests a second with bursts of 400, a saga cap of 192
in-flight orders per merchant, and 128 calls in flight per provider. globex and initech sent 20
orders a second each in every variant; in `noisy` and `slow`, acme also offered 1,000 a second,
paying through the secondary provider, which in `slow` answered 2 s late while the load ran.
Each variant ran 5 times for 30 s, interleaved, after a warm-up.

```
week7 at 4e0e19e468, started 2026-12-13T05:35:08Z
Intel(R) Xeon(R) Processor @ 2.10GHz, 4 cores, 15.7 GiB
quiet {'globex': 20, 'initech': 20}, noisy {'acme': 1000}, 5 runs of 30s, slow provider +2000 ms

variant  merchant  created  429s     completed  saga p50       saga p99        saga max
solo     globex    3,004    0        3,004      22.7 ms ±13%   34.4 ms ±43%    46.0 ms ±66%
solo     initech   3,004    0        3,004      22.7 ms ±12%   35.2 ms ±32%    53.9 ms ±59%
noisy    acme      31,983   118,023  31,983     9,252 ms ±33%  14,048 ms ±31%  19,658 ms ±24%
noisy    globex    2,997    0        2,997      1,046 ms ±10%  2,166 ms ±26%   2,722 ms ±92%
noisy    initech   2,997    0        2,997      1,038 ms ±13%  2,119 ms ±38%   2,748 ms ±39%
slow     acme      31,977   118,028  31,977     27,560 ms ±8%  49,081 ms ±11%  50,687 ms ±11%
slow     globex    3,000    0        3,000      247 ms ±18%    867 ms ±31%     1,315 ms ±32%
slow     initech   3,002    0        3,002      248 ms ±19%    889 ms ±52%     1,527 ms ±47%

bound: quiet saga p99 <= 2 x solo + 100 ms
  noisy  globex     2,166 ms vs solo 34.4 ms (x62.97), limit 169 ms: OVER
  noisy  initech    2,119 ms vs solo 35.2 ms (x60.19), limit 170 ms: OVER
  slow   globex     867 ms vs solo 34.4 ms (x25.22), limit 169 ms: OVER
  slow   initech    889 ms vs solo 35.2 ms (x25.24), limit 170 ms: OVER
  problem: noisy: globex saga p99 2166.1 ms is over 168.8 ms (2 x solo 34.4 ms + 100 ms)
  problem: noisy: initech saga p99 2118.6 ms is over 170.4 ms (2 x solo 35.2 ms + 100 ms)
  problem: slow: globex saga p99 867.4 ms is over 168.8 ms (2 x solo 34.4 ms + 100 ms)
  problem: slow: initech saga p99 888.6 ms is over 170.4 ms (2 x solo 35.2 ms + 100 ms)
bound does NOT hold
```

## What it shows

- **The rate limit works as specified.** acme was refused about 118,000 times per variant and
  created 6,400 orders per 30 s run, the burst of 400 plus 200 a second. No request from anyone
  failed, and every order completed.
- **The bound does not hold on this machine.** Next to acme, the quiet merchants' saga p99 rises
  from 35 ms to 2.1-2.2 s, about 60 times as much; with acme's provider slow it is 0.87-0.89 s.
  The written bound, 2 x solo p99 + 100 ms (about 170 ms), is missed in every comparison.
- **The cause is capacity, not the claim order.** This VM tops out near 190 orders a second (the
  week 6 benchmark found 175-200), so one merchant inside its default limit of 200 a second
  saturates it on its own. The saga's fair claim does give the quiet merchants their slots, but
  every step then waits for the same CPU and connection pool as acme's 192 orders in flight.
  When acme's provider is slow, its orders sit in the bulkhead instead, so less CPU is spent and
  the quiet merchants do better.

## Diagnostic runs

One run each, 10-20 s, same machine and build; quiet merchants' saga p99:

| Change | Solo | Noisy | Slow |
|---|---|---|---|
| Defaults (pilot, 10 s) | 59-62 ms | 3.6-4.8 s | 1.2 s |
| `MERCHANT_MAX_IN_FLIGHT=32` (10 s) | 61-66 ms | 1.2 s | - |
| acme at 150/s, within its limit, no refusals (20 s) | 54 ms | 1.0-1.1 s, acme's own p99 1.05 s | - |
| `RATE_LIMIT_RATE=100 RATE_LIMIT_BURST=200` (20 s) | 50-55 ms | 1.4-1.5 s | 0.65-0.66 s |

A smaller merchant cap helps but does not close the gap. At 150 a second, with no refusals at
all, every merchant's latency is the same: that is the instance's ceiling, shared fairly. Halving
the rate limit still leaves the burst and roughly 900 refusals a second competing for the same 4
vCPUs. Making the bound hold needs admission sized to what the instance can actually run, and
cheaper refusals; that is the next task in #29.
