-- One row per action an operator took on an order through the operator API, written in the same
-- transaction as the action itself: an action can't commit without its row, and a row can't exist
-- for an action that rolled back. Refused actions change nothing and leave no row; they are in the
-- request log.
--
-- The table is append-only: a trigger refuses UPDATE and DELETE, so a row says what happened for
-- as long as it is kept. There is no foreign key to orders, because the record of what was done to
-- an order has to be able to outlive the order's own row.
--
-- A new table, so this takes no lock on anything the application is using.

CREATE TABLE operator_actions (
    id               uuid        PRIMARY KEY,
    order_id         uuid        NOT NULL,
    merchant_id      text        NOT NULL,
    operator         text        NOT NULL,
    action           text        NOT NULL,
    reason           text        NOT NULL,
    expected_version bigint      NOT NULL,
    version_after    bigint      NOT NULL,
    state_before     text        NOT NULL,
    state_after      text        NOT NULL,
    request_id       text,
    traceparent      text,
    event_id         uuid        NOT NULL UNIQUE,
    created_at       timestamptz NOT NULL,

    CONSTRAINT operator_actions_known_action CHECK (action IN ('retry', 'resolve')),
    CONSTRAINT operator_actions_operator_named CHECK (length(operator) BETWEEN 1 AND 64),
    CONSTRAINT operator_actions_reason_length CHECK (length(reason) BETWEEN 1 AND 500),
    -- Every action is a fenced write, which moves the order's version on.
    CONSTRAINT operator_actions_version_moved CHECK (version_after > expected_version),
    CONSTRAINT operator_actions_traceparent CHECK (
        traceparent IS NULL
        OR traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$')
);

-- What was done to one order, newest first.
CREATE INDEX operator_actions_order ON operator_actions (order_id, created_at DESC);

CREATE FUNCTION operator_actions_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'operator_actions is append-only: % refused', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END
$$;

CREATE TRIGGER operator_actions_append_only
    BEFORE UPDATE OR DELETE ON operator_actions
    FOR EACH ROW EXECUTE FUNCTION operator_actions_append_only();
