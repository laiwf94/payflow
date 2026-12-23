-- VALIDATE CONSTRAINT takes SHARE UPDATE EXCLUSIVE, which doesn't block reads or writes, so it
-- runs in its own migration rather than inside V48's exclusive lock.

ALTER TABLE orders VALIDATE CONSTRAINT orders_address_sealed;
ALTER TABLE orders_archive VALIDATE CONSTRAINT orders_address_sealed;
