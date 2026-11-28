-- Step 1.11a1 (ADR 0023, note from 1.11a1): a quarantine reason may contain digits. Migration 8 allowed only
-- upper-case letters and underscores, so INVALID_UTF8 broke the check: the store's transaction failed and it
-- retried the same batch forever, holding back every quarantine record behind it (found by the hostile-input
-- e2e scenario). Every reason name of QuarantineReason fits the new pattern; a unit test keeps it that way.
-- The migration runner applies this file in one transaction. Never edit it after release.

ALTER TABLE isp_catalog.quarantined_records
    DROP CONSTRAINT quarantined_records_reason_check,
    ADD CONSTRAINT quarantined_records_reason_check CHECK (reason ~ '^[A-Z][A-Z0-9_]{1,62}$');
