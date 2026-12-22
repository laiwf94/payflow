-- The archiver picks finished orders that haven't changed for payflow.archive.after, oldest first
-- (see OrderArchiver). Finished orders are exactly those without a next attempt, so this partial
-- index holds them by last change and the pick reads only the batch it moves, however many orders
-- the table holds. The saga's writes to live orders never touch it; an order enters it once, when
-- it finishes, and moves within it when a refund settles. Built outside a transaction; see V7 for
-- recovering a failed build.

CREATE INDEX CONCURRENTLY orders_finished_updated
    ON orders (updated_at) WHERE next_attempt_at IS NULL;
