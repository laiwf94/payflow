-- Merchant API keys, moved out of PAYFLOW_API_KEYS into the database so operators can create and
-- revoke them at runtime (security.ApiKeyStore, the operator API's /ops/api-keys). A key is kept
-- only as the SHA-256 of what the merchant presents, as before; key_prefix is the first seven
-- characters of a key made here (pf_ and four more), shown so people can tell keys apart, and is
-- NULL for a key imported from PAYFLOW_API_KEYS, where only the hash was ever known.
--
-- Rows are never deleted: a revoked key stays as the record of who revoked it and when, and its
-- hash stays unique, so the import can never bring a revoked key back. A trigger refuses DELETE
-- and every UPDATE except revoking a live key once and moving last_used_at.
--
-- A new table, so this takes no lock on anything the application is using.

CREATE TABLE api_keys (
    id           uuid        PRIMARY KEY,
    merchant_id  text        NOT NULL,
    key_hash     bytea       NOT NULL,
    key_prefix   text,
    label        text,
    created_by   text        NOT NULL,
    created_at   timestamptz NOT NULL,
    revoked_by   text,
    revoked_at   timestamptz,
    last_used_at timestamptz,

    CONSTRAINT api_keys_hash_unique UNIQUE (key_hash),
    CONSTRAINT api_keys_merchant_format CHECK (merchant_id ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
    CONSTRAINT api_keys_hash_length CHECK (octet_length(key_hash) = 32),
    CONSTRAINT api_keys_prefix_format CHECK (key_prefix IS NULL OR key_prefix ~ '^pf_[A-Za-z0-9_-]{4}$'),
    CONSTRAINT api_keys_label_length CHECK (label IS NULL OR length(label) BETWEEN 1 AND 100),
    CONSTRAINT api_keys_created_by CHECK (length(created_by) BETWEEN 1 AND 64),
    CONSTRAINT api_keys_revoked_together CHECK ((revoked_at IS NULL) = (revoked_by IS NULL)),
    CONSTRAINT api_keys_revoked_by CHECK (revoked_by IS NULL OR length(revoked_by) BETWEEN 1 AND 64)
);

-- A merchant's keys, oldest first, for the operator listing.
CREATE INDEX api_keys_merchant ON api_keys (merchant_id, created_at, id);

CREATE FUNCTION api_keys_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND (to_jsonb(NEW) - 'revoked_at' - 'revoked_by' - 'last_used_at')
           = (to_jsonb(OLD) - 'revoked_at' - 'revoked_by' - 'last_used_at')
       AND (OLD.revoked_at IS NULL
            OR (NEW.revoked_at = OLD.revoked_at AND NEW.revoked_by = OLD.revoked_by))
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'api_keys_guard: keys are revoked, never deleted or changed (% refused)', TG_OP
        USING ERRCODE = 'check_violation', CONSTRAINT = 'api_keys_guard';
END
$$;

CREATE TRIGGER api_keys_guard BEFORE UPDATE OR DELETE ON api_keys
    FOR EACH ROW EXECUTE FUNCTION api_keys_guard();
