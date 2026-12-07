-- The saga's claim shares the workers between merchants: it walks the merchants that have live
-- orders, then takes each one's oldest due orders (see OrderRepository.claimDue). One index serves
-- both, (merchant_id, next_attempt_at) over live orders only, the same rows V1's orders_due held.
-- orders_due was only read by the old claim, so it is dropped once the new index exists, and
-- each step's write still maintains one due index, not two. While a rolling deploy runs, the old
-- binary's claim scans the new index instead, which holds only live orders. Both statements run
-- outside a transaction; see V7 for recovering a failed build.

CREATE INDEX CONCURRENTLY orders_merchant_due
    ON orders (merchant_id, next_attempt_at) WHERE next_attempt_at IS NOT NULL;

DROP INDEX CONCURRENTLY orders_due;
