-- Phase 2 part 2.1a (ADR 0030): search prunes segments by event time. A segment holds one event-time window of at most
-- 15 minutes (window_minutes IN (1, 5, 15)), and the writer and the reconciler already refuse a segment with a row
-- outside its window (segment-writer verification). This constraint makes the catalog refuse such a segment as well,
-- so the pruning query can bound its index scan by the longest window and still never miss a segment. Adding it
-- checks every existing row; it fails, and nothing changes, if one does not hold.
-- The migration runner applies this file in one transaction. Never edit it after release.

ALTER TABLE isp_catalog.segments
    ADD CONSTRAINT segments_event_span_check
    CHECK (event_time_max_ns - event_time_min_ns < window_minutes::bigint * 60000000000);
