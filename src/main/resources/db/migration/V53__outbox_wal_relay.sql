-- What the WAL relay (payflow.outbox.relay.mode=wal) reads: the outbox's inserts, under the
-- partitioned table's own name whichever day's partition holds the row, so partitions created or
-- dropped later need no change here. Updates, deletes and truncates are not published: the relay
-- has no use for them, and partition maintenance and cleanup would only fill the stream.
--
-- A publication costs nothing until a replication slot decodes it; with wal_level below logical
-- the server only warns that nothing can be published yet. The slot is created by the relay on
-- first use, which needs wal_level=logical and a role with REPLICATION.
CREATE PUBLICATION payflow_outbox FOR TABLE outbox
    WITH (publish = 'insert', publish_via_partition_root = true);

-- One row per slot the relay created. drained_at is set once the events committed before the
-- slot existed, which its stream will never carry, were published the polling way.
CREATE TABLE outbox_wal_slots (
    slot        text        PRIMARY KEY,
    created_at  timestamptz NOT NULL,
    drained_at  timestamptz
);
