-- Partitions the outbox by day of created_at (UTC), so that old events leave by dropping a
-- partition instead of deleting rows, and the relay's queries only read the days that can hold
-- unpublished events. OutboxPartitions creates days ahead and drops days past retention.
--
-- No rows are copied. The existing table becomes the first partition, outbox_legacy, covering
-- everything before tomorrow; it takes today's events until midnight and is dropped like any other
-- day once it is past retention and fully published. Attaching it reads the table once to check
-- that every row is in range, under the exclusive lock that the rename takes: writers wait for
-- that read, which takes about a second per few million rows. On a database whose outbox is empty
-- (a new install) the old table is dropped and daily partitions start yesterday.
--
-- Rows whose created_at falls on a day with no partition go to outbox_default, so a write never
-- fails for want of a partition. Only that partition is cleaned up by deleting rows.
--
-- Events of one order are still written once per order version, so (aggregate_id, aggregate_seq)
-- stays unique in practice; a partitioned table can only enforce uniqueness that includes
-- created_at, so the outbox no longer checks it.

ALTER TABLE outbox RENAME TO outbox_legacy;
ALTER INDEX outbox_unpublished RENAME TO outbox_legacy_unpublished;
ALTER INDEX outbox_unpublished_id RENAME TO outbox_legacy_unpublished_id;
DROP INDEX outbox_published_at;
ALTER TABLE outbox_legacy RENAME CONSTRAINT outbox_event_id_key TO outbox_legacy_event_id_key;
ALTER TABLE outbox_legacy RENAME CONSTRAINT outbox_seq_unique TO outbox_legacy_seq_unique;
ALTER TABLE outbox_legacy
    DROP CONSTRAINT outbox_pkey,
    ADD CONSTRAINT outbox_legacy_pkey PRIMARY KEY USING INDEX outbox_id_created_at;
-- The ids carry on from the same sequence, which moves to the new table.
ALTER SEQUENCE outbox_id_seq OWNED BY NONE;

CREATE TABLE outbox (
    id              bigint      NOT NULL DEFAULT nextval('outbox_id_seq'),
    event_id        uuid        NOT NULL,
    aggregate_id    uuid        NOT NULL,
    aggregate_seq   bigint      NOT NULL,
    event_type      text        NOT NULL,
    payload         jsonb       NOT NULL,
    correlation_id  text        NOT NULL,
    created_at      timestamptz NOT NULL,
    published_at    timestamptz,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

ALTER SEQUENCE outbox_id_seq OWNED BY outbox.id;

-- The relay's working set, as before. The old table's indexes match and are attached, not built.
CREATE INDEX outbox_unpublished ON outbox (aggregate_id, aggregate_seq) WHERE published_at IS NULL;
CREATE INDEX outbox_unpublished_id ON outbox (id) WHERE published_at IS NULL;

DO $$
DECLARE
    today date := (now() AT TIME ZONE 'UTC')::date;
    first date;
    d     date;
BEGIN
    IF EXISTS (SELECT 1 FROM outbox_legacy) THEN
        EXECUTE format(
            'ALTER TABLE outbox ATTACH PARTITION outbox_legacy FOR VALUES FROM (MINVALUE) TO (%L)',
            (today + 1)::timestamp AT TIME ZONE 'UTC');
        first := today + 1;
    ELSE
        DROP TABLE outbox_legacy;
        first := today - 1;
    END IF;
    FOR d IN SELECT generate_series(first, today + 3, interval '1 day')::date LOOP
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF outbox FOR VALUES FROM (%L) TO (%L)',
            'outbox_p' || to_char(d, 'YYYYMMDD'),
            d::timestamp AT TIME ZONE 'UTC',
            (d + 1)::timestamp AT TIME ZONE 'UTC');
    END LOOP;
END
$$;

CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;
-- Cleanup deletes published rows from the default partition only, oldest first.
CREATE INDEX outbox_default_published_at ON outbox_default (published_at)
    WHERE published_at IS NOT NULL;
