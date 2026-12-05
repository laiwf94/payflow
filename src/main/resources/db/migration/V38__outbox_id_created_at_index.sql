-- The key the partitioned outbox needs: a partitioned table's primary key must include its
-- partition column, created_at. V39 makes this index the existing table's primary key and attaches
-- the table as the first partition, so the index is built here, CONCURRENTLY, without blocking
-- writes, instead of under V39's exclusive lock.
--
-- Flyway runs a migration that contains only such statements outside a transaction. If the build
-- fails it leaves an INVALID index behind: DROP INDEX CONCURRENTLY outbox_id_created_at, then start
-- the service again.

CREATE UNIQUE INDEX CONCURRENTLY outbox_id_created_at ON outbox (id, created_at);
