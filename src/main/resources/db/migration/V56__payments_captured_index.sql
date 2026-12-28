-- Reconciliation lists the tenders of one provider captured in one settlement day (see
-- reconcile/Reconciler), live and archived, so these partial indexes hold captured tenders by
-- provider and capture time, and the list reads only that day. Every row captured before V55 has a
-- null captured_at and stays out of both. Built outside a transaction; see V7 for recovering a
-- failed build.

CREATE INDEX CONCURRENTLY payments_provider_captured
    ON payments (provider, captured_at) WHERE captured_at IS NOT NULL;

CREATE INDEX CONCURRENTLY payments_archive_provider_captured
    ON payments_archive (provider, captured_at) WHERE captured_at IS NOT NULL;
