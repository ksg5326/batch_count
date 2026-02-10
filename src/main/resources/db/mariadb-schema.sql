-- ================================================
-- MariaDB Schema for batch_count
-- ================================================

CREATE DATABASE IF NOT EXISTS batch_count
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE batch_count;

-- Summary table: a_id별 중복 제거된 b_id 개수
CREATE TABLE IF NOT EXISTS batch_count_summary (
    a_id              VARCHAR(255) NOT NULL PRIMARY KEY COMMENT 'Unique identifier for a_id',
    distinct_b_count  BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'Count of distinct b_ids',
    last_updated_at   TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3)
                      ON UPDATE CURRENT_TIMESTAMP(3) COMMENT 'Last sync time',
    INDEX idx_last_updated (last_updated_at)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  ROW_FORMAT = DYNAMIC
  COMMENT = 'Aggregated distinct b_id counts per a_id';

-- ================================================
-- Usage Examples
-- ================================================

-- Query specific a_id
-- SELECT a_id, distinct_b_count, last_updated_at
-- FROM batch_count_summary
-- WHERE a_id = 'some_a_id';

-- Query top a_ids by count
-- SELECT a_id, distinct_b_count, last_updated_at
-- FROM batch_count_summary
-- ORDER BY distinct_b_count DESC
-- LIMIT 100;

-- Query recently updated a_ids
-- SELECT a_id, distinct_b_count, last_updated_at
-- FROM batch_count_summary
-- ORDER BY last_updated_at DESC
-- LIMIT 100;

-- Check total stats
-- SELECT
--     COUNT(*) as total_a_ids,
--     SUM(distinct_b_count) as total_distinct_b_ids,
--     AVG(distinct_b_count) as avg_distinct_b_count,
--     MIN(distinct_b_count) as min_distinct_b_count,
--     MAX(distinct_b_count) as max_distinct_b_count
-- FROM batch_count_summary;
