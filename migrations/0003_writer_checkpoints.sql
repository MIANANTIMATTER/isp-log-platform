-- Step 1.9 (ADR 0021): the segment writer's consumer position, stored with the segments it covers.
-- One transaction registers the segments and advances these rows, so a crash can never leave a
-- segment searchable without its offsets, or offsets advanced without their segment.

CREATE TABLE isp_catalog.writer_checkpoints (
    consumer_group text NOT NULL CHECK (consumer_group ~ '^[A-Za-z0-9._-]{1,128}$'),
    -- Topic name and topic id, so a recreated topic starts from zero instead of a stale offset.
    topic          text NOT NULL CHECK (length(topic) BETWEEN 1 AND 256),
    partition_id   integer NOT NULL CHECK (partition_id >= 0),
    next_offset    bigint NOT NULL CHECK (next_offset >= 0),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic, partition_id)
);

-- The highest ingest position committed per input stream. Positions arrive in order within a
-- partition, so a position at or below this value is a replay of a row already in a segment.
CREATE TABLE isp_catalog.writer_stream_positions (
    consumer_group text NOT NULL,
    topic          text NOT NULL,
    partition_id   integer NOT NULL,
    stream         text NOT NULL CHECK (length(stream) BETWEEN 1 AND 512),
    max_position   bigint NOT NULL CHECK (max_position >= 0),
    PRIMARY KEY (consumer_group, topic, partition_id, stream),
    FOREIGN KEY (consumer_group, topic, partition_id)
        REFERENCES isp_catalog.writer_checkpoints (consumer_group, topic, partition_id)
);

GRANT SELECT, INSERT, UPDATE ON isp_catalog.writer_checkpoints, isp_catalog.writer_stream_positions
    TO catalog_writer;
GRANT SELECT ON isp_catalog.writer_checkpoints, isp_catalog.writer_stream_positions
    TO catalog_auditor;
