-- The W3C traceparent of the request that created each order, so the saga, the refund worker and
-- every provider call they make join that request's trace; and the traceparent of each outbox
-- event, which the relay sends as a Kafka header so consumers join it too. Both are written as
-- version 00. Orders and events written before this column existed keep it NULL and start a trace
-- of their own when they are next worked on.
--
-- The columns are new, so every existing row is NULL and passes the check. NOT VALID skips the
-- full-table scan under ADD COLUMN's ACCESS EXCLUSIVE lock; V42 validates it under a lock that
-- lets reads and writes continue. New rows are checked either way. Adding a nullable column
-- without a default to the partitioned outbox changes only the catalog, for every partition.

ALTER TABLE orders
    ADD COLUMN traceparent text,
    ADD CONSTRAINT orders_traceparent CHECK (
        traceparent IS NULL
        OR traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$') NOT VALID;

ALTER TABLE outbox ADD COLUMN traceparent text;
