-- Operators resolve reconciliation findings through the operator API (reconcile/Findings,
-- ops/web/OpsFindingController), and every resolve and reopen is kept.
--
-- A finding carries its current resolution: when, by whom, what was decided (resolution) and why.
-- All four are set together or not at all. The decision is one of:
--   corrected     the money was put right: the provider booked a correcting line, or payflow
--                 refunded or captured what it owed
--   written_off   the difference is accepted as it is (a fee the provider took, an amount too small
--                 to chase)
--   not_an_error  the finding is wrong: test traffic, a reference that was never payflow's
--
-- reconciliation_findings is two migrations old and holds a handful of rows per provider and day,
-- so the new columns, constraint and indexes are added directly: the scan and the brief ACCESS
-- EXCLUSIVE lock cover a few rows. Columns without a default change only the catalog.
ALTER TABLE reconciliation_findings
    ADD COLUMN resolved_at       timestamptz,
    ADD COLUMN resolved_by       text,
    ADD COLUMN resolution        text,
    ADD COLUMN resolution_reason text,
    ADD CONSTRAINT reconciliation_findings_resolved CHECK (
        (resolved_at IS NULL) = (resolved_by IS NULL)
        AND (resolved_at IS NULL) = (resolution IS NULL)
        AND (resolved_at IS NULL) = (resolution_reason IS NULL)),
    ADD CONSTRAINT reconciliation_findings_resolution CHECK (
        resolution IN ('corrected', 'written_off', 'not_an_error'));

-- The listing pages by (detected_at, id), oldest first; open findings, the default and what the
-- age alert counts, have an index of their own. The (detected_at) index V55 made is covered by the
-- full one.
DROP INDEX reconciliation_findings_detected;
CREATE INDEX reconciliation_findings_listed ON reconciliation_findings (detected_at, id);
CREATE INDEX reconciliation_findings_open ON reconciliation_findings (detected_at, id)
    WHERE resolved_at IS NULL;

-- What a finding says never changes once recorded; only its resolution does, and a finding is
-- never deleted. A trigger refuses anything else, so the record an operator resolved is the one the
-- reconciler wrote.
CREATE FUNCTION reconciliation_findings_fixed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'reconciliation_findings are never deleted'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF (OLD.id, OLD.provider, OLD.settlement_date, OLD.kind, OLD.movement, OLD.subject,
            OLD.provider_id, OLD.payment_reference, OLD.order_id, OLD.payment_id, OLD.refund_id,
            OLD.expected_minor, OLD.settled_minor, OLD.currency, OLD.settled_currency,
            OLD.detected_at)
        IS DISTINCT FROM
        (NEW.id, NEW.provider, NEW.settlement_date, NEW.kind, NEW.movement, NEW.subject,
            NEW.provider_id, NEW.payment_reference, NEW.order_id, NEW.payment_id, NEW.refund_id,
            NEW.expected_minor, NEW.settled_minor, NEW.currency, NEW.settled_currency,
            NEW.detected_at) THEN
        RAISE EXCEPTION 'only the resolution of a reconciliation finding can change'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER reconciliation_findings_fixed
    BEFORE UPDATE OR DELETE ON reconciliation_findings
    FOR EACH ROW EXECUTE FUNCTION reconciliation_findings_fixed();

-- The audit trail: one row per resolve or reopen, written in the transaction that changes the
-- finding, so the two commit together or not at all. Append-only, like operator_actions (V43).
CREATE TABLE reconciliation_finding_actions (
    id          uuid        PRIMARY KEY,
    finding_id  uuid        NOT NULL REFERENCES reconciliation_findings (id),
    action      text        NOT NULL,
    resolution  text,
    operator    text        NOT NULL,
    reason      text        NOT NULL,
    request_id  text,
    created_at  timestamptz NOT NULL,

    CONSTRAINT reconciliation_finding_actions_action CHECK (action IN ('resolve', 'reopen')),
    CONSTRAINT reconciliation_finding_actions_resolution CHECK (
        (action = 'resolve') = (resolution IS NOT NULL)
        AND resolution IN ('corrected', 'written_off', 'not_an_error')),
    CONSTRAINT reconciliation_finding_actions_operator CHECK (length(operator) BETWEEN 1 AND 64),
    CONSTRAINT reconciliation_finding_actions_reason CHECK (length(reason) BETWEEN 1 AND 500)
);

CREATE INDEX reconciliation_finding_actions_finding
    ON reconciliation_finding_actions (finding_id, created_at);

CREATE FUNCTION reconciliation_finding_actions_append_only() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'reconciliation_finding_actions is append-only: % refused', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END
$$;

CREATE TRIGGER reconciliation_finding_actions_append_only
    BEFORE UPDATE OR DELETE ON reconciliation_finding_actions
    FOR EACH ROW EXECUTE FUNCTION reconciliation_finding_actions_append_only();
