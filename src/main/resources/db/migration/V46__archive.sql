-- Archive tables for finished orders. An order that has been finished for a while (see
-- order/OrderArchiver) moves here with its tenders, refunds and refund shares, in batches, so the
-- live tables the saga, the claim and every write work on stay the size of recent business. The
-- archive is read through: every lookup of an order, its tenders or its refunds reads both, so an
-- archived order answers exactly as it did before it moved. An archived order that is written to
-- again (a refund, a redaction) moves back first, in the same transaction as the write.
--
-- Same columns in the same order, and the same CHECK constraints by name and definition, so a row
-- the live table accepted is accepted here and one moved back is accepted there; ArchiveSchemaTest
-- holds each pair to that, so a later migration that adds a column or a rule to one must add it to
-- the other. LIKE copies the columns, NOT NULLs, defaults and CHECKs; keys, unique constraints and
-- foreign keys are declared below, between archive tables, and only the indexes reads use.
-- Triggers are not copied: an archived row never changes (archive_immutable below), so the
-- triggers that judge changes have nothing to judge.
--
-- New, empty tables and CREATE OR REPLACE of two trigger functions: nothing here locks a live
-- table beyond a catalog entry, so the migration is safe while orders are being taken.

CREATE TABLE orders_archive (LIKE orders INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE orders_archive
    ADD CONSTRAINT orders_archive_pkey PRIMARY KEY (id),
    ADD CONSTRAINT orders_archive_merchant_reference UNIQUE (merchant_id, merchant_reference),
    -- Only finished orders are archived: never scheduled and never leased.
    ADD CONSTRAINT orders_archive_finished CHECK (next_attempt_at IS NULL AND lease_token IS NULL);
-- A merchant's listing walks both tables on the same key (see OrderRepository.list).
CREATE INDEX orders_archive_merchant_created_id ON orders_archive (merchant_id, created_at, id);

CREATE TABLE payments_archive (LIKE payments INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE payments_archive
    ADD CONSTRAINT payments_archive_pkey PRIMARY KEY (id),
    ADD CONSTRAINT payments_archive_order_position UNIQUE (order_id, position),
    ADD CONSTRAINT payments_archive_order_id_fkey
        FOREIGN KEY (order_id) REFERENCES orders_archive (id);

CREATE TABLE refunds_archive (LIKE refunds INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE refunds_archive
    ADD CONSTRAINT refunds_archive_pkey PRIMARY KEY (id),
    ADD CONSTRAINT refunds_archive_order_id_fkey
        FOREIGN KEY (order_id) REFERENCES orders_archive (id),
    -- A refund still running keeps its order live.
    ADD CONSTRAINT refunds_archive_settled CHECK (state <> 'PENDING' AND lease_token IS NULL);
CREATE INDEX refunds_archive_order ON refunds_archive (order_id, created_at);

CREATE TABLE refund_allocations_archive (
    LIKE refund_allocations INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE refund_allocations_archive
    ADD CONSTRAINT refund_allocations_archive_pkey PRIMARY KEY (refund_id, payment_id),
    ADD CONSTRAINT refund_allocations_archive_seq UNIQUE (refund_id, seq),
    ADD CONSTRAINT refund_allocations_archive_refund_id_fkey
        FOREIGN KEY (refund_id) REFERENCES refunds_archive (id),
    ADD CONSTRAINT refund_allocations_archive_payment_id_fkey
        FOREIGN KEY (payment_id) REFERENCES payments_archive (id),
    ADD CONSTRAINT refund_allocations_archive_settled CHECK (state <> 'PENDING');
CREATE INDEX refund_allocations_archive_payment ON refund_allocations_archive (payment_id);

-- Archived rows are moved in and out, never changed in place.
CREATE FUNCTION archive_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'archive_immutable: % rows are moved in and out, never updated', TG_TABLE_NAME
        USING ERRCODE = 'check_violation', CONSTRAINT = 'archive_immutable';
END
$$;

CREATE TRIGGER orders_archive_immutable BEFORE UPDATE ON orders_archive
    FOR EACH ROW EXECUTE FUNCTION archive_immutable();
CREATE TRIGGER payments_archive_immutable BEFORE UPDATE ON payments_archive
    FOR EACH ROW EXECUTE FUNCTION archive_immutable();
CREATE TRIGGER refunds_archive_immutable BEFORE UPDATE ON refunds_archive
    FOR EACH ROW EXECUTE FUNCTION archive_immutable();
CREATE TRIGGER refund_allocations_archive_immutable BEFORE UPDATE ON refund_allocations_archive
    FOR EACH ROW EXECUTE FUNCTION archive_immutable();

-- Moving an order back inserts it into orders as it was, so two insert triggers must let it be:
-- the previous state must stay what it was (an insert otherwise starts the transition history
-- over, which orders_legal_transition refuses for anything but PENDING), and the tender mirror must
-- not add a tender (the order's own tenders come back with it). The transaction that moves order X
-- back sets payflow.archive to 'restore:X' (transaction-local, see OrderRepository.restore), so
-- the exception applies to that one order and nothing else, even if the setting outlives the move.
-- Older binaries never set it and see no change.

CREATE OR REPLACE FUNCTION orders_record_previous_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF current_setting('payflow.archive', true) IS DISTINCT FROM 'restore:' || NEW.id THEN
            NEW.previous_state := NULL;
        END IF;
    ELSIF NEW.state IS DISTINCT FROM OLD.state THEN
        NEW.previous_state := OLD.state;
    ELSE
        NEW.previous_state := OLD.previous_state;
    END IF;
    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION payments_mirror_single_tender() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('payflow.archive', true) = 'restore:' || NEW.id THEN
        RETURN NULL;
    END IF;
    IF EXISTS (SELECT 1 FROM payments WHERE order_id = NEW.id AND position > 1) THEN
        RETURN NULL;
    END IF;
    INSERT INTO payments (id, order_id, position, method, provider, amount_minor, currency,
        state, provider_payment_id, authorize_key, capture_key, reauthorize_key,
        captured_minor, refunded_minor, authorization_expires_at, reauthorized_at,
        created_at, updated_at)
    VALUES (gen_random_uuid(), NEW.id, 1, NEW.payment_method, 'primary', NEW.amount_minor,
        NEW.currency,
        payments_single_tender_state(NEW.state, NEW.payment_id, NEW.captured_minor,
            NEW.refunded_minor, NEW.failure_code),
        NEW.payment_id, 'authorize-' || NEW.id, 'capture-' || NEW.id, 'reauthorize-' || NEW.id,
        NEW.captured_minor, NEW.refunded_minor, NEW.authorization_expires_at,
        NEW.reauthorized_at, NEW.created_at, NEW.updated_at)
    ON CONFLICT (order_id, position) DO UPDATE SET
        state = EXCLUDED.state,
        provider_payment_id = EXCLUDED.provider_payment_id,
        captured_minor = EXCLUDED.captured_minor,
        refunded_minor = EXCLUDED.refunded_minor,
        authorization_expires_at = EXCLUDED.authorization_expires_at,
        reauthorized_at = EXCLUDED.reauthorized_at,
        updated_at = EXCLUDED.updated_at;
    RETURN NULL;
END
$$;
