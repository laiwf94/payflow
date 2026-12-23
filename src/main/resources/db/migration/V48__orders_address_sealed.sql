-- The shipping address encrypted at rest (see security.FieldCipher and OrderRepository). A new
-- order stores the whole address as one encrypted field here, in the text form
-- sealed:v1:<key id>:<nonce>:<ciphertext>, bound to the order's merchant and id; shipping_address
-- then keeps only the country, which is not personal on its own. Orders written before this, or
-- while PAYFLOW_SEAL_ADDRESSES is false, have NULL here and the whole address in shipping_address
-- until the re-encryption job (security.FieldReencryptor) seals it. A redacted order has neither.
--
-- orders_archive gets the same column and check, so the archive stays the live table's twin
-- (ArchiveSchemaTest), and its update trigger now lets exactly one change through: the
-- re-encryption job sealing or resealing an archived address, which changes these two columns and
-- nothing else. Every other update of an archived order is still refused.
--
-- ADD COLUMN without a default and NOT VALID checks are catalog changes; V49 validates the checks
-- under a lock that lets reads and writes continue. Every existing row is NULL here and passes.

ALTER TABLE orders
    ADD COLUMN shipping_address_sealed text,
    ADD CONSTRAINT orders_address_sealed CHECK (
        shipping_address_sealed IS NULL
        OR (shipping_address_sealed LIKE 'sealed:v1:%'
            AND redacted_at IS NULL
            AND shipping_address = jsonb_build_object('country', shipping_address -> 'country')))
        NOT VALID;

ALTER TABLE orders_archive
    ADD COLUMN shipping_address_sealed text,
    ADD CONSTRAINT orders_address_sealed CHECK (
        shipping_address_sealed IS NULL
        OR (shipping_address_sealed LIKE 'sealed:v1:%'
            AND redacted_at IS NULL
            AND shipping_address = jsonb_build_object('country', shipping_address -> 'country')))
        NOT VALID;

CREATE FUNCTION orders_archive_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - 'shipping_address' - 'shipping_address_sealed')
           = (to_jsonb(OLD) - 'shipping_address' - 'shipping_address_sealed')
       AND NEW.shipping_address_sealed IS NOT NULL
       AND NEW.shipping_address = jsonb_build_object('country', OLD.shipping_address -> 'country')
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'archive_immutable: % rows are moved in and out, never updated', TG_TABLE_NAME
        USING ERRCODE = 'check_violation', CONSTRAINT = 'archive_immutable';
END
$$;

DROP TRIGGER orders_archive_immutable ON orders_archive;
CREATE TRIGGER orders_archive_immutable BEFORE UPDATE ON orders_archive
    FOR EACH ROW EXECUTE FUNCTION orders_archive_immutable();
