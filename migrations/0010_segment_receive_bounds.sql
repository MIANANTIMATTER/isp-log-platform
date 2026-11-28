-- Step 1.10e1 (ADR 0024): each segment's receive-time bounds, so that range reconciliation reads only the files
-- that can hold rows received in a range. Event-time bounds cannot do that: in monitor mode an accepted event
-- can carry any event time. Metadata only. Segments registered before this migration keep NULL bounds and are
-- always read, so a missing bound never hides a row.
-- The migration runner applies this file in one transaction. Never edit it after release.

ALTER TABLE isp_catalog.segments
    ADD COLUMN receive_time_min_ns bigint,
    ADD COLUMN receive_time_max_ns bigint,
    ADD CONSTRAINT segments_receive_bounds_check CHECK (
        (receive_time_min_ns IS NULL AND receive_time_max_ns IS NULL)
        OR (receive_time_min_ns IS NOT NULL AND receive_time_max_ns IS NOT NULL
            AND receive_time_min_ns <= receive_time_max_ns)
    );

CREATE INDEX segments_receive_idx ON isp_catalog.segments (receive_time_min_ns, receive_time_max_ns)
    WHERE status = 'published';

-- Stored quarantine records are found by receive time, then by the file their archive reference names.
CREATE INDEX quarantined_records_receive_idx ON isp_catalog.quarantined_records (receive_time);

-- Grants are unchanged: catalog_writer already inserts whole segment rows, and its UPDATE stays limited to the
-- status columns, so recorded bounds cannot be changed afterwards.
