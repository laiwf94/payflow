-- The re-encryption job (security.FieldReencryptor) looks for addresses sealed with a retired key,
-- and for addresses not sealed at all, among orders not redacted. These partial indexes on the
-- key id, the third ':'-separated part of the sealed value (NULL for an unsealed address), let it
-- read only those rows: once a rotation is done, a pass costs two empty index probes per table,
-- however many orders there are. Built outside a transaction; see V7 for recovering a failed
-- build.

CREATE INDEX CONCURRENTLY orders_address_key
    ON orders ((split_part(shipping_address_sealed, ':', 3))) WHERE redacted_at IS NULL;
CREATE INDEX CONCURRENTLY orders_archive_address_key
    ON orders_archive ((split_part(shipping_address_sealed, ':', 3))) WHERE redacted_at IS NULL;
