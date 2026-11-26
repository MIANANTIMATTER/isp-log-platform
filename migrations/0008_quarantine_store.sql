-- Step 1.10c1 (ADR 0023): the durable quarantine store's catalog. Metadata only (ADR 0006): the original
-- bytes and the reason detail stay in the quarantine files under storage.quarantine_root.
-- Nothing here is ever deleted automatically: no role is granted DELETE.
-- The migration runner applies this file in one transaction. Never edit it after release.

CREATE TABLE isp_catalog.quarantine_files (
    file_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    relative_path    text NOT NULL UNIQUE CHECK (relative_path ~ '^[0-9]{4}/[0-9]{2}/[0-9]{2}/[A-Za-z0-9._-]{1,200}\.parquet$'),
    format_version   integer NOT NULL CHECK (format_version = 1),
    sha256           text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes       bigint NOT NULL CHECK (size_bytes > 0),
    record_count     integer NOT NULL CHECK (record_count > 0),
    receive_time_min timestamptz,
    receive_time_max timestamptz,
    writer           text NOT NULL CHECK (length(writer) BETWEEN 1 AND 128),
    registered_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (receive_time_min IS NULL OR receive_time_min <= receive_time_max)
);

-- One row per quarantined record. quarantine_id (<stream>@<position>) is unique, so a record read again
-- after a crash can never be stored twice.
CREATE TABLE isp_catalog.quarantined_records (
    quarantine_id   text PRIMARY KEY CHECK (length(quarantine_id) BETWEEN 1 AND 600),
    file_id         bigint NOT NULL REFERENCES isp_catalog.quarantine_files (file_id),
    row_number      integer NOT NULL CHECK (row_number >= 0),
    ingest_id       text CHECK (ingest_id ~ '^[0-9a-f]{32}$'),
    reason          text NOT NULL CHECK (reason ~ '^[A-Z][A-Z_]{1,62}$'),
    tenant_id       text NOT NULL CHECK (length(tenant_id) <= 63),
    device_id       text NOT NULL CHECK (length(device_id) <= 63),
    receive_time    timestamptz,
    raw_length      bigint NOT NULL CHECK (raw_length >= 0),
    truncated       boolean NOT NULL,
    raw_archive_ref text NOT NULL CHECK (length(raw_archive_ref) <= 1000),
    UNIQUE (file_id, row_number)
);
CREATE INDEX quarantined_records_reason_idx ON isp_catalog.quarantined_records (reason, device_id);
CREATE INDEX quarantined_records_device_idx ON isp_catalog.quarantined_records (device_id, receive_time);
CREATE INDEX quarantined_records_ingest_idx ON isp_catalog.quarantined_records (ingest_id);

-- The writer registers files and records. Admins and auditors read. Normal users (catalog_reader) see
-- nothing of quarantine (the Phase 2 rule). No role may delete.
GRANT SELECT, INSERT ON isp_catalog.quarantine_files, isp_catalog.quarantined_records TO catalog_writer;
GRANT SELECT ON isp_catalog.quarantine_files, isp_catalog.quarantined_records TO catalog_admin, catalog_auditor;
