-- When the order's personal data was redacted (POST /v1/orders/{id}/redact), or NULL. Redacting
-- overwrites shipping_address with only its country in the same statement that sets this, so a
-- set redacted_at means the row holds no name, street, city or postal code. Only an order the
-- saga has finished with can be redacted, and a finished order only moves between finished
-- states (a refund settling), so the check below holds for as long as the row exists.
--
-- The column is new, so every existing row is NULL and passes. NOT VALID skips the full-table scan
-- under ADD COLUMN's ACCESS EXCLUSIVE lock; V45 validates it under a lock that lets reads and
-- writes continue. New rows are checked either way.

ALTER TABLE orders
    ADD COLUMN redacted_at timestamptz,
    ADD CONSTRAINT orders_redacted_finished CHECK (
        redacted_at IS NULL
        OR (state IN ('COMPLETED', 'PARTIALLY_REFUNDED', 'REFUNDED', 'FAILED', 'CANCELLED')
            AND shipping_address = jsonb_build_object('country', shipping_address -> 'country')))
        NOT VALID;
