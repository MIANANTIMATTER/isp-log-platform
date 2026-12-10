-- Phase 2 part 2.2b1 (ADR 0012, step 5): the SHA-256 of each segment's page-index region, so search can check the page
-- index before it trusts its min/max values to skip pages. Parquet has no checksum over the page index, and a damaged
-- value could skip a page that holds a match. Segments written before part 2.2b have none: all three columns stay
-- NULL and search reads them with row-group statistics or checks nothing, as before. Either all three are set or none.
-- The migration runner applies this file in one transaction. Never edit it after release.

ALTER TABLE isp_catalog.segments
    ADD COLUMN page_index_offset bigint,
    ADD COLUMN page_index_length bigint,
    ADD COLUMN page_index_sha256 text,
    ADD CONSTRAINT segments_page_index_check CHECK (
        (page_index_offset IS NULL AND page_index_length IS NULL AND page_index_sha256 IS NULL)
        -- IS NOT NULL on each: a NULL inside the comparisons would make the whole check NULL, which passes.
        OR (page_index_offset IS NOT NULL AND page_index_length IS NOT NULL AND page_index_sha256 IS NOT NULL
            AND page_index_offset >= 4 AND page_index_length > 0
            AND page_index_offset + page_index_length <= size_bytes
            AND page_index_sha256 ~ '^[0-9a-f]{64}$')
    );
