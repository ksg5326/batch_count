-- ================================================
-- ClickHouse Schema for batch_count
-- ================================================

-- 1. Raw 데이터 테이블
CREATE TABLE IF NOT EXISTS event_raw (
    a_id            String,
    b_id            String,
    event_time      DateTime64(3) DEFAULT now64(3),
    partition_date  Date DEFAULT toDate(event_time)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(partition_date)
ORDER BY (a_id, b_id, event_time)
SETTINGS index_granularity = 8192
TTL partition_date + INTERVAL 90 DAY;

COMMENT ON TABLE event_raw IS 'Raw event data from Kafka event_log topic';

-- 2. 집계 테이블 (AggregatingMergeTree)
CREATE TABLE IF NOT EXISTS event_aggregated (
    a_id                String,
    b_id_distinct_state AggregateFunction(uniq, String)
) ENGINE = AggregatingMergeTree()
ORDER BY a_id
SETTINGS index_granularity = 8192;

COMMENT ON TABLE event_aggregated IS 'Pre-aggregated distinct b_id counts using HyperLogLog';

-- 3. Materialized View (자동 집계)
CREATE MATERIALIZED VIEW IF NOT EXISTS event_aggregated_mv
TO event_aggregated AS
SELECT
    a_id,
    uniqState(b_id) AS b_id_distinct_state
FROM event_raw
GROUP BY a_id;

COMMENT ON VIEW event_aggregated_mv IS 'Automatically aggregates event_raw inserts into event_aggregated';

-- 4. 읽기 전용 View (최종 count)
CREATE VIEW IF NOT EXISTS event_count_view AS
SELECT
    a_id,
    uniqMerge(b_id_distinct_state) AS distinct_b_count
FROM event_aggregated
GROUP BY a_id;

COMMENT ON VIEW event_count_view IS 'Final view for querying distinct b_id counts by a_id';

-- ================================================
-- Usage Examples
-- ================================================

-- Query distinct b_id count for specific a_id
-- SELECT a_id, distinct_b_count
-- FROM event_count_view
-- WHERE a_id = 'some_a_id';

-- Query all counts
-- SELECT a_id, distinct_b_count
-- FROM event_count_view
-- ORDER BY distinct_b_count DESC
-- LIMIT 100;

-- Check raw data volume
-- SELECT count(*) as total_events,
--        uniq(a_id) as unique_a_ids,
--        min(event_time) as oldest_event,
--        max(event_time) as newest_event
-- FROM event_raw;

-- Check aggregated table size
-- SELECT count(*) as unique_a_ids,
--        sum(uniqMerge(b_id_distinct_state)) as total_distinct_b_ids
-- FROM event_aggregated;
