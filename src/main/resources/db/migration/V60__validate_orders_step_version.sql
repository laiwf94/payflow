-- VALIDATE CONSTRAINT takes SHARE UPDATE EXCLUSIVE, which doesn't block reads or writes, so it
-- runs in its own migration rather than inside V59's exclusive lock.

ALTER TABLE orders VALIDATE CONSTRAINT orders_step_version;
ALTER TABLE orders_archive VALIDATE CONSTRAINT orders_step_version;
