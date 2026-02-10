# batch_count

Quarkus 기반 고성능 통계 엔진 - a_id별 중복 제거된 b_id 개수 집계

## Architecture

```
Kafka event_log (20 partitions)
         ↓
   EventLogConsumer → In-Memory Buffer + Message 보관
         ↓
   ClickHouse Flush (Batch 5000건 or 3초)
         ↓
   Kafka ACK (데이터 유실 방지)
         ↓
   ClickHouse AggregatingMergeTree + Materialized View
         ↓
   Scheduler (1분) → MariaDB Batch Upsert

Kafka close topic → CloseEventConsumer → 즉시 MariaDB 동기화
```

## Key Features

- ✅ **데이터 유실 방지**: ClickHouse flush 완료 후 Kafka ACK
- ✅ **고성능**: Batch 처리 + Reactive Kafka + AggregatingMergeTree
- ✅ **운영 수준**: Health check, Metrics, Graceful shutdown
- ✅ **확장성**: 20 partitions 병렬 처리

## Requirements

- Java 17+
- Maven 3.8+
- Kafka 2.8+
- ClickHouse 22.8+
- MariaDB 10.6+

## Quick Start

### 1. Database Setup

**ClickHouse:**
```bash
# Run schema
clickhouse-client < src/main/resources/db/clickhouse-schema.sql
```

**MariaDB:**
```bash
# Run schema
mysql -u root -p < src/main/resources/db/mariadb-schema.sql

# Create user
mysql -u root -p -e "
CREATE USER IF NOT EXISTS 'batch_user'@'%' IDENTIFIED BY 'batch_password';
GRANT ALL PRIVILEGES ON batch_count.* TO 'batch_user'@'%';
FLUSH PRIVILEGES;
"
```

### 2. Kafka Topics

```bash
# Create event_log topic (20 partitions)
kafka-topics --create --topic event_log --partitions 20 --replication-factor 1 \
  --bootstrap-server localhost:9092

# Create close topic
kafka-topics --create --topic close --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092

# Create DLQ topics
kafka-topics --create --topic event_log_dlq --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092
kafka-topics --create --topic close_dlq --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 3. Configuration

Edit `src/main/resources/application.properties`:

```properties
# Kafka
kafka.bootstrap.servers=localhost:9092

# ClickHouse
batch.clickhouse.jdbc-url=jdbc:clickhouse://localhost:8123/default
batch.clickhouse.username=default
batch.clickhouse.password=

# MariaDB
quarkus.datasource.jdbc.url=jdbc:mariadb://localhost:3306/batch_count
quarkus.datasource.username=batch_user
quarkus.datasource.password=batch_password
```

### 4. Build & Run

**Development mode:**
```bash
mvn quarkus:dev
```

**Production build:**
```bash
mvn clean package
java -jar target/quarkus-app/quarkus-run.jar
```

**Docker:**
```bash
mvn clean package
docker build -f src/main/docker/Dockerfile.jvm -t batch-count:1.0.0 .
docker run -p 8080:8080 batch-count:1.0.0
```

## API Endpoints

### Health Check
```bash
# Liveness
curl http://localhost:8080/health/live

# Readiness
curl http://localhost:8080/health/ready
```

### Metrics (Prometheus)
```bash
curl http://localhost:8080/metrics
```

**Key metrics:**
- `kafka_events_consumed_total`: Kafka 메시지 소비 수
- `clickhouse_flush_total`: ClickHouse flush 횟수
- `clickhouse_flush_failed_total`: Flush 실패 횟수
- `clickhouse_buffer_size`: 현재 버퍼 크기
- `kafka_ack_total`: ACK 성공 수
- `kafka_nack_total`: NACK 수
- `mariadb_sync_total`: MariaDB 동기화 횟수
- `mariadb_upsert_total`: Upsert 성공 수

## Message Format

### event_log topic
```json
{
  "a_id": "user_12345",
  "b_id": ["item_1", "item_2", "item_3", "..."]
}
```

### close topic
```json
{
  "a_id": "user_12345"
}
```

## Performance Tuning

### Kafka Consumer
- `max.poll.records=500`: 한 번에 500건 처리
- `max.poll.interval.ms=300000`: 5분 내 처리 완료
- `session.timeout.ms=45000`: Rebalancing 여유 시간

### ClickHouse
- `batch.clickhouse.batch.max-size=5000`: 버퍼 크기
- `batch.clickhouse.batch.flush-interval-ms=3000`: Flush 주기

### MariaDB
- `batch.mariadb.sync.cron=0 * * * * ?`: 동기화 주기 (1분)
- `batch.mariadb.sync.batch-size=1000`: Upsert 배치 크기

### JVM
```bash
java -XX:+UseG1GC \
     -XX:MaxGCPauseMillis=200 \
     -Xms1g -Xmx2g \
     -jar target/quarkus-app/quarkus-run.jar
```

## Monitoring

### ClickHouse Queries

**Check raw data:**
```sql
SELECT count(*) as total_events,
       uniq(a_id) as unique_a_ids,
       min(event_time) as oldest,
       max(event_time) as newest
FROM event_raw;
```

**Check aggregated counts:**
```sql
SELECT a_id, distinct_b_count
FROM event_count_view
ORDER BY distinct_b_count DESC
LIMIT 100;
```

### MariaDB Queries

**Check summary:**
```sql
SELECT a_id, distinct_b_count, last_updated_at
FROM batch_count_summary
ORDER BY last_updated_at DESC
LIMIT 100;
```

**Stats:**
```sql
SELECT COUNT(*) as total_a_ids,
       SUM(distinct_b_count) as total_distinct_b_ids,
       AVG(distinct_b_count) as avg_count
FROM batch_count_summary;
```

## Troubleshooting

### High Kafka Lag
- Check `clickhouse.buffer.size` metric
- Increase `batch.clickhouse.batch.max-size`
- Decrease `batch.clickhouse.batch.flush-interval-ms`

### ClickHouse Insert Errors
- Check `clickhouse_flush_failed_total` metric
- Verify ClickHouse connection: `SELECT 1`
- Check ClickHouse logs

### MariaDB Sync Failures
- Check `mariadb_sync_error_total` metric
- Verify MariaDB connection and permissions
- Check slow query log

### Memory Issues
- Monitor JVM heap usage
- Reduce `batch.clickhouse.batch.max-size`
- Increase JVM heap: `-Xmx2g` → `-Xmx4g`

## Development

### Run Tests
```bash
mvn test
```

### Code Coverage
```bash
mvn verify
```

## License

Proprietary

## Contact

For support, contact: your-team@example.com
