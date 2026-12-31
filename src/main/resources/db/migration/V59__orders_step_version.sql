-- The version of the saga's steps that last drove each order (see saga.SagaStep#VERSION and
-- "Mixed versions" in docs/DESIGN.md). A worker claims only orders at or below its own version and
-- stamps its version on every fenced write, so once a release that changes what a state means has
-- touched an order, an older release still running beside it during a rollout leaves that order
-- alone instead of resuming it with the old meaning.
--
-- Every existing order, and every order a release from before this column inserts, is version 1:
-- the steps as they were when the column arrived. Releases from before this column don't filter
-- on it, which is safe because version 1 is all they know.
--
-- ADD COLUMN with a constant default is a catalog change (no table rewrite). orders_archive gets
-- the same column, so the archive stays the live table's twin (ArchiveSchemaTest) and the archiver's
-- INSERT ... SELECT * still lines up.

ALTER TABLE orders
    ADD COLUMN step_version smallint NOT NULL DEFAULT 1,
    ADD CONSTRAINT orders_step_version CHECK (step_version >= 1) NOT VALID;

ALTER TABLE orders_archive
    ADD COLUMN step_version smallint NOT NULL DEFAULT 1,
    ADD CONSTRAINT orders_step_version CHECK (step_version >= 1) NOT VALID;
