-- Reconciliation against the providers' settlement reports (see reconcile/Reconciler).
--
-- When a tender's money was captured. A capture is the one write that moves captured_minor off
-- zero, so a trigger stamps the row's own updated_at (the writer's clock, as every other time on
-- the row) on that write, whichever code path makes it: the saga's steps, the orders mirror of the
-- expand phase, or a test's SQL. Rows captured before this migration keep a null captured_at:
-- they are never in a reconciled day's own list, but a provider line still finds them by
-- reference. The archive twin gets the column too (ArchiveSchemaTest), and needs no trigger,
-- since archived rows are only copied in and out.
--
-- ADD COLUMN without a default changes only the catalog: no rewrite, no scan, and only a brief
-- ACCESS EXCLUSIVE lock on each table.
ALTER TABLE payments ADD COLUMN captured_at timestamptz;
ALTER TABLE payments_archive ADD COLUMN captured_at timestamptz;

CREATE FUNCTION payments_stamp_captured_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.captured_minor > 0 AND NEW.captured_at IS NULL
            AND (TG_OP = 'INSERT' OR OLD.captured_minor = 0) THEN
        NEW.captured_at := NEW.updated_at;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER payments_stamp_captured_at
    BEFORE INSERT OR UPDATE OF captured_minor ON payments
    FOR EACH ROW EXECUTE FUNCTION payments_stamp_captured_at();

-- The providers' settlement lines as payflow fetched them: the provider's side of every
-- comparison, kept so a finding can always be checked against what the provider said, and so a
-- line fetched for one day's margin is still there when the next day is reconciled.
--
-- order_id, position and refund_id are parsed from the references payflow sent (a tender's
-- reference is its order id, with "-<position>" after the first tender; a refund share's is its
-- refund's id). They are null on a line whose reference is not one of payflow's, which can only be
-- extra. movement tells the three kinds of line apart:
--   capture   money a capture took
--   refund    money a merchant's refund gave back, one line per share (refund_reference = refund id)
--   reversal  money the saga gave back undoing a captured order that then failed (refund_reference
--             = 'reverse-' || the provider's payment id); it has no refund row, only the tender's
--             refunded_minor
CREATE TABLE settlement_lines (
    id                  uuid        PRIMARY KEY,
    provider            text        NOT NULL,
    line_id             text        NOT NULL,
    movement            text        NOT NULL,
    provider_payment_id text        NOT NULL,
    provider_refund_id  text,
    payment_reference   text        NOT NULL,
    refund_reference    text,
    order_id            uuid,
    position            smallint,
    refund_id           uuid,
    amount_minor        bigint      NOT NULL,
    currency            text        NOT NULL,
    settled_at          timestamptz NOT NULL,
    fetched_at          timestamptz NOT NULL,

    -- A provider never reuses a line id; the reference is in the key as well so that a simulator
    -- that restarted its ids can't make a new line look like one already stored.
    CONSTRAINT settlement_lines_unique UNIQUE (provider, line_id, payment_reference),
    CONSTRAINT settlement_lines_movement CHECK (movement IN ('capture', 'refund', 'reversal')),
    CONSTRAINT settlement_lines_refund_named CHECK (
        (movement = 'capture') = (provider_refund_id IS NULL)),
    CONSTRAINT settlement_lines_refund_id CHECK (refund_id IS NULL OR movement = 'refund'),
    CONSTRAINT settlement_lines_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT settlement_lines_currency_format CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT settlement_lines_tender CHECK ((order_id IS NULL) = (position IS NULL))
);

CREATE INDEX settlement_lines_settled ON settlement_lines (provider, settled_at);
CREATE INDEX settlement_lines_tender ON settlement_lines (order_id, position)
    WHERE order_id IS NOT NULL;
CREATE INDEX settlement_lines_refund ON settlement_lines (refund_id)
    WHERE movement = 'refund' AND refund_id IS NOT NULL;

-- One row per provider and settlement day: who is reconciling it (a lease, so two instances don't
-- both fetch the same report) and, once done, what was compared and found.
CREATE TABLE reconciliation_runs (
    provider        text        NOT NULL,
    settlement_date date        NOT NULL,
    owner           uuid        NOT NULL,
    lease_until     timestamptz NOT NULL,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz,
    lines_fetched   integer,
    movements       integer,
    findings        integer,

    PRIMARY KEY (provider, settlement_date),
    CONSTRAINT reconciliation_runs_counts CHECK (
        (finished_at IS NULL) = (lines_fetched IS NULL)
        AND (finished_at IS NULL) = (movements IS NULL)
        AND (finished_at IS NULL) = (findings IS NULL))
);

-- What reconciliation found, one row per disagreement:
--   missing    payflow captured or refunded money the provider's report doesn't show
--   extra      the provider's report shows money payflow has no record of
--   mismatched both know the movement, but the amounts or currencies differ
-- subject is the movement's identity, so a day reconciled again, or a movement reached from two
-- days, never records the same disagreement twice: the tender's id for a capture or a reversal,
-- the refund and tender ids for a refund share, and the provider's id with the reference for an
-- extra line.
CREATE TABLE reconciliation_findings (
    id                  uuid        PRIMARY KEY,
    provider            text        NOT NULL,
    settlement_date     date        NOT NULL,
    kind                text        NOT NULL,
    movement            text        NOT NULL,
    subject             text        NOT NULL,
    provider_id         text,
    payment_reference   text        NOT NULL,
    order_id            uuid,
    payment_id          uuid,
    refund_id           uuid,
    expected_minor      bigint,
    settled_minor       bigint,
    currency            text        NOT NULL,
    settled_currency    text,
    detected_at         timestamptz NOT NULL,

    CONSTRAINT reconciliation_findings_subject UNIQUE (provider, movement, kind, subject),
    CONSTRAINT reconciliation_findings_kind CHECK (kind IN ('missing', 'extra', 'mismatched')),
    CONSTRAINT reconciliation_findings_movement CHECK (
        movement IN ('capture', 'refund', 'reversal')),
    CONSTRAINT reconciliation_findings_amounts CHECK (CASE kind
        WHEN 'missing' THEN expected_minor IS NOT NULL AND settled_minor IS NULL
            AND payment_id IS NOT NULL
        WHEN 'extra' THEN expected_minor IS NULL AND settled_minor IS NOT NULL
            AND provider_id IS NOT NULL
        WHEN 'mismatched' THEN expected_minor IS NOT NULL AND settled_minor IS NOT NULL
            AND payment_id IS NOT NULL AND settled_currency IS NOT NULL
            AND (expected_minor <> settled_minor OR currency <> settled_currency)
        END),
    CONSTRAINT reconciliation_findings_refund_named CHECK (
        movement <> 'refund' OR kind = 'extra' OR refund_id IS NOT NULL)
);

CREATE INDEX reconciliation_findings_detected ON reconciliation_findings (detected_at);
