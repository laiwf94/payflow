-- What the WAL relay (payflow.outbox.relay.mode=wal) has sent, without updating the outbox.
--
-- Every outbox row records the transaction that wrote it, in xid. The relay records in
-- outbox_wal_slots.sent_snapshot a snapshot whose every committed transaction it has sent to Kafka
-- and confirmed, so a row has been sent when published_at is set (the polling relay, or the WAL
-- relay's drain of what came before its slot) or when its xid is visible in that snapshot. The
-- backlog gauges, partition drops, default-partition cleanup, replays and a switch back to polling
-- all read it (OutboxSent says how).
--
-- The column is added without a default, which needs no rewrite and no scan: rows written before
-- now keep a null xid, which only published_at can mark sent. The default then applies to new rows
-- only. pg_current_xact_id() is the writing transaction's top-level id, the one snapshots list.
ALTER TABLE outbox ADD COLUMN xid xid8;
ALTER TABLE outbox ALTER COLUMN xid SET DEFAULT pg_current_xact_id();

-- Rows the polling relay hasn't marked, by transaction: in WAL mode that is every row, and the
-- backlog is the few at or above the snapshot's xmin. Built over the existing rows, all null.
CREATE INDEX outbox_unpublished_xid ON outbox (xid) WHERE published_at IS NULL;

-- The latest snapshot the relay's confirmed position covers, and when it was recorded.
ALTER TABLE outbox_wal_slots
    ADD COLUMN sent_snapshot pg_snapshot,
    ADD COLUMN sent_at timestamptz;
