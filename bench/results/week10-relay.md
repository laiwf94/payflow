# Week 10: the polling relay against the WAL relay

`bench/run.sh` at 50, 100 and 200 orders/s, five interleaved runs of 30 s per rate after a 30 s
warm-up at 200/s, once with `RELAY_MODE=polling` and once with `RELAY_MODE=wal`, back to back on
one 4-vCPU cloud VM (Xeon @ 2.60GHz, 15.7 GiB). Postgres 17.10, Redpanda v25.2.9, OpenJDK
25.0.5 and k6 v1.4.2 ran on the same host, with `synchronous_commit` on. Both runs used
`wal_level=logical` (`PG_WAL_LEVEL=logical` for the polling one), so the relay is the only
difference. The build is 77fd741 for both.

- **polling**: [week10-relay-polling.json](week10-relay-polling.json)
- **wal**: [week10-relay-wal.json](week10-relay-wal.json)

## What each order costs

| Offered load | Outbox updates per order, polling | WAL | WAL kB per order, polling | WAL | Commits per order, polling | WAL |
|---|---|---|---|---|---|---|
| 50/s | 5.00 | 0 | 23.3 | 19.2 (-18%) | 11.4 | 11.0 (noise) |
| 100/s | 5.00 | 0 | 22.9 | 19.1 (-17%) | 9.26 | 8.88 (-4%) |
| 200/s | 5.00 | 0 | 23.0 | 19.1 (-17%) | 6.13 | 6.40 (noise) |

An order in this benchmark writes five events. The polling relay updates each one once to mark
it published. The WAL relay updates none, and the ranges don't overlap at any rate. Each of those
updates writes a new row version, plus its index entries and its WAL record, and leaves a dead
version for vacuum. Without them an order writes about 4 kB less WAL, a sixth of the total.

Commits per order barely move. The polling relay marks a whole batch in the transaction that
sends it, so it costs one commit per batch, not one per event. The WAL relay's own commits (a
marker about once a second while events flow, and the snapshot recorded after it) cost about as
much. With no load, the WAL run committed 37.6 times a second against the polling run's 53.7,
because the polling relay no longer polls the outbox. That idle rate is subtracted from both.

## Latency and throughput

| Offered load | Saga p99, polling | WAL | API p99, polling | WAL | Orders/s, polling | WAL |
|---|---|---|---|---|---|---|
| 50/s | 32.9 ms | 26.0 ms (noise) | 10.6 ms | 7.40 ms (noise) | 50.0 | 50.0 |
| 100/s | 70.8 ms | 40.4 ms (-43%) | 21.3 ms | 11.7 ms (-45%) | 100 | 100 |
| 200/s | 625 ms | 632 ms (noise) | 215 ms | 223 ms (noise) | 198 | 198 |

At 100/s, saga and API p99 drop by more than 40%, with ranges that don't overlap. At 50/s every
median is lower, but the ranges overlap. At 200/s this host is at its ceiling, as in week 6:
whether a run tips into queueing depends on the moment, the spreads are up to 530%, and the two
relays can't be told apart. Neither run had an API error or an unfinished order.

The two runs were played one after the other (polling first), not interleaved with each other, so
drift on the VM between them would show up as a difference. The cost metrics don't depend on
timing, and their ranges are tight: a spread of 6% or less, except 19% for the polling relay's WAL at
200/s. Treat the
latency gain at 100/s as real for this host only.

## Full comparison

`bench/compare.py --markdown week10-relay-polling.json week10-relay-wal.json`:

Environments differ:
  settings.relay_mode: 'polling' -> 'wal'

| rate | metric | week10-polling median [range] | week10-wal median [range] | change | verdict |
|---|---|---|---|---|---|
| 50/s | orders/s | 50.0 [50.0-50.0] | 50.0 [50.0-50.0] | +0.0% | noise |
| 50/s | api p50 | 4.60 ms [4.10-5.70] | 4.30 ms [4.10-4.80] | -6.5% | noise |
| 50/s | api p99 | 10.6 ms [7.90-17.3] | 7.40 ms [6.40-9.40] | -30.2% | noise |
| 50/s | saga p50 | 20.4 ms [17.9-23.2] | 18.3 ms [17.5-20.6] | -10.3% | noise |
| 50/s | saga p99 | 32.9 ms [28.5-60.0] | 26.0 ms [22.0-36.7] | -21.0% | noise |
| 50/s | commits/order | 11.4 [10.2-11.5] | 11.0 [10.9-11.1] | -3.8% | noise |
| 50/s | outbox upd/order | 5.00 [5.00-5.00] | 0.00 [0.00-0.00] | -100.0% | better |
| 50/s | WAL kB/order | 23.3 [22.8-23.4] | 19.2 [19.2-20.2] | -17.6% | better |
| 100/s | orders/s | 100 [99.9-100] | 100 [99.9-100] | +0.0% | noise |
| 100/s | api p50 | 6.60 ms [5.50-8.20] | 5.10 ms [4.80-6.20] | -22.7% | noise |
| 100/s | api p99 | 21.3 ms [12.8-28.1] | 11.7 ms [8.30-12.1] | -45.1% | better |
| 100/s | saga p50 | 29.5 ms [23.3-33.0] | 21.7 ms [20.0-23.9] | -26.4% | noise |
| 100/s | saga p99 | 70.8 ms [48.5-89.4] | 40.4 ms [31.1-46.1] | -42.9% | better |
| 100/s | commits/order | 9.26 [9.07-9.41] | 8.88 [8.84-8.92] | -4.1% | better |
| 100/s | outbox upd/order | 5.00 [5.00-5.00] | 0.00 [0.00-0.00] | -100.0% | better |
| 100/s | WAL kB/order | 22.9 [22.8-23.1] | 19.1 [18.9-19.1] | -16.6% | better |
| 200/s | orders/s | 198 [183-199] | 198 [193-199] | -0.3% | noise |
| 200/s | api p50 | 75.3 ms [32.6-245] | 79.5 ms [54.5-128] | +5.6% | noise |
| 200/s | api p99 | 215 ms [71.0-850] | 223 ms [139-567] | +3.4% | noise |
| 200/s | saga p50 | 337 ms [148-1,865] | 356 ms [240-569] | +5.6% | noise |
| 200/s | saga p99 | 625 ms [263-3,588] | 632 ms [453-1,621] | +1.1% | noise |
| 200/s | commits/order | 6.13 [5.97-6.51] | 6.40 [6.18-6.59] | +4.4% | noise |
| 200/s | outbox upd/order | 5.00 [5.00-5.00] | 0.00 [0.00-0.00] | -100.0% | better |
| 200/s | WAL kB/order | 23.0 [23.0-27.3] | 19.1 [19.0-20.0] | -17.0% | better |
