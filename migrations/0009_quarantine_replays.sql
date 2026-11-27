-- Step 1.10c4 (ADR 0023 addendum): replay claims, so that each stored quarantine record is replayed exactly
-- once and a run can resume after a crash. Metadata only. Nothing is ever deleted: no role is granted DELETE.
-- The migration runner applies this file in one transaction. Never edit it after release.

-- One row per replayed original. A run claims a batch and commits, then writes the lines to Kafka, and marks
-- them sent once Kafka has acknowledged them. A claim without sent_at is sent again, with the same generation,
-- by the next run: the worker sees the same receipt key and keeps one copy.
CREATE TABLE isp_catalog.quarantine_replays (
    quarantine_id text PRIMARY KEY REFERENCES isp_catalog.quarantined_records (quarantine_id),
    ingest_id     text NOT NULL CHECK (ingest_id ~ '^[0-9a-f]{32}$'),
    generation    integer NOT NULL CHECK (generation >= 1),
    run_id        text NOT NULL CHECK (length(run_id) BETWEEN 1 AND 64),
    actor         text NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    claimed_at    timestamptz NOT NULL DEFAULT now(),
    sent_at       timestamptz,
    UNIQUE (ingest_id, generation)
);
CREATE INDEX quarantine_replays_unsent_idx ON isp_catalog.quarantine_replays (claimed_at) WHERE sent_at IS NULL;

GRANT SELECT, INSERT ON isp_catalog.quarantine_replays TO catalog_writer;
GRANT UPDATE (sent_at) ON isp_catalog.quarantine_replays TO catalog_writer;
GRANT SELECT ON isp_catalog.quarantine_replays TO catalog_admin, catalog_auditor;
