-- Reconciliation lists the refund shares that succeeded in one settlement day (see
-- reconcile/Reconciler), live and archived. A share's row is never updated once it has settled
-- (refund_allocations_legal_transition), so updated_at of a succeeded share is when it settled, and
-- these partial indexes hold exactly those by that time. Built outside a transaction; see V7 for
-- recovering a failed build.

CREATE INDEX CONCURRENTLY refund_allocations_succeeded
    ON refund_allocations (updated_at) WHERE state = 'SUCCEEDED';

CREATE INDEX CONCURRENTLY refund_allocations_archive_succeeded
    ON refund_allocations_archive (updated_at) WHERE state = 'SUCCEEDED';
