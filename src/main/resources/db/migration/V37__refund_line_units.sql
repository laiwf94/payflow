-- Which units of each sku a line refund holds (#85), so the next line refund can take the units
-- no live refund holds and be priced at them. Before this, the next refund was priced by counting
-- the units held and taking the ones after that count, which is wrong once a line refund has
-- failed: its units are free again, but refunds made after it still hold the units after them.
--
-- The value is {"<sku>": [[<first unit>, <count>], ...]}, units numbered from 0 across the
-- order's lines for that sku in their order, runs ascending and not touching. It is null for a
-- refund of an amount, and for line refunds an older binary makes during a rolling upgrade; those
-- are given the lowest free units in the order they were made, which is what the count assumed.
--
-- A nullable column with no default is a catalog change: no rewrite, and the ACCESS EXCLUSIVE
-- lock is held only for the moment the catalog changes.

ALTER TABLE refunds ADD COLUMN line_units jsonb;
