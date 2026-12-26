-- Replays of sent events: an operator asks for the order events created in [from_at, to_at) to be
-- sent again, into a topic of their own, at most `rate` events a second (POST /ops/event-replays).
-- EventReplayer works through each running replay in outbox id order and records how far it got in
-- cursor_id after Kafka acknowledges every batch, so a replay whose instance dies goes on from there
-- on another instance once its lease runs out, and a paused replay goes on from there when resumed.
--
-- The events come from the outbox itself, which keeps published events for payflow.outbox.retention
-- (the replay window). Partition maintenance keeps any day a running or paused replay still covers,
-- even past retention, until the replay completes or is cancelled.

CREATE TABLE event_replays (
    id            uuid        PRIMARY KEY,
    topic         text        NOT NULL,
    from_at       timestamptz NOT NULL,
    to_at         timestamptz NOT NULL,
    rate          integer     NOT NULL,
    state         text        NOT NULL,
    -- The outbox id of the last event replayed (or the start the operator gave); only higher ids
    -- are read.
    cursor_id     bigint      NOT NULL DEFAULT 0,
    replayed      bigint      NOT NULL DEFAULT 0,
    requested_by  text        NOT NULL,
    reason        text        NOT NULL,
    request_id    text,
    updated_by    text        NOT NULL,
    lease_token   uuid,
    lease_until   timestamptz,
    created_at    timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    CONSTRAINT event_replays_range CHECK (from_at < to_at),
    CONSTRAINT event_replays_rate CHECK (rate BETWEEN 1 AND 100000),
    CONSTRAINT event_replays_cursor CHECK (cursor_id >= 0 AND replayed >= 0),
    CONSTRAINT event_replays_state CHECK (state IN ('running', 'paused', 'completed', 'cancelled')),
    CONSTRAINT event_replays_finished CHECK (
        (state IN ('completed', 'cancelled')) = (finished_at IS NOT NULL))
);

-- What the replayer claims from and what partition maintenance keeps.
CREATE INDEX event_replays_unfinished ON event_replays (created_at)
    WHERE state IN ('running', 'paused');
-- The operator listing, newest first.
CREATE INDEX event_replays_created ON event_replays (created_at DESC, id DESC);
