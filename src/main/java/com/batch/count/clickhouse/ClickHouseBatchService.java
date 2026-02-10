package com.batch.count.clickhouse;

import com.batch.count.kafka.offset.OffsetTracker;
import com.batch.count.model.FlattenedEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.quarkus.scheduler.Scheduled;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * ClickHouse 배치 서비스 (ClickHouse Batch Service)
 *
 * 이 클래스는 이벤트를 모아서 한꺼번에 ClickHouse 데이터베이스에 저장하는 역할을 합니다.
 *
 * 초등학생 예시:
 * 편지를 우체통에 넣는 것과 비슷합니다.
 * - 편지가 올 때마다 바로 배달하면 (개별 처리) → 비효율적, 시간과 돈이 많이 듦
 * - 편지를 모아서 한 번에 배달하면 (배치 처리) → 효율적, 시간과 돈 절약
 *
 * 이 서비스가 하는 일:
 * 1. 이벤트들을 버퍼(임시 저장소)에 모읍니다
 * 2. 버퍼가 가득 차거나 일정 시간이 지나면 한꺼번에 데이터베이스에 저장합니다
 * 3. 저장에 성공하면 커밋할 오프셋 정보를 준비합니다 (EventLogConsumer가 커밋 수행)
 * 4. 저장에 실패하면 오프셋을 커밋하지 않아서 카프카가 같은 메시지를 다시 보냅니다
 *
 * 오프셋 커밋 흐름 (지연 커밋 패턴):
 * - 이 서비스는 직접 카프카에 커밋하지 않습니다 (KafkaConsumer는 thread-safe하지 않으므로)
 * - 대신 pendingCommit에 커밋할 오프셋을 저장합니다
 * - EventLogConsumer의 poll 루프가 pendingCommit을 가져가서 커밋합니다
 *
 * 배치 처리의 장점:
 * - 데이터베이스 연결 횟수가 줄어듭니다
 * - 네트워크 비용이 줄어듭니다
 * - 전체적인 처리 속도가 빨라집니다
 */
@ApplicationScoped
public class ClickHouseBatchService {

    private static final Logger LOG = Logger.getLogger(ClickHouseBatchService.class);

    /**
     * 배치 최대 크기 (Max Size)
     *
     * 버퍼에 최대 몇 개의 이벤트를 모을 수 있는지 정합니다.
     * 이 개수만큼 모이면 자동으로 데이터베이스에 저장합니다.
     *
     * 예: maxSize=5000이면 5000개의 이벤트가 모이면 자동으로 flush
     * 기본값: 5000개
     */
    @ConfigProperty(name = "batch.clickhouse.batch.max-size", defaultValue = "5000")
    int maxSize;

    /**
     * Flush 주기 (Flush Interval)
     *
     * 몇 밀리초(1/1000초)마다 버퍼를 비우고 데이터베이스에 저장할지 정합니다.
     * 버퍼가 가득 차지 않아도 이 시간이 지나면 자동으로 저장합니다.
     *
     * 예: flushIntervalMs=3000이면 3초마다 버퍼에 있는 데이터를 저장
     * 기본값: 3000ms (3초)
     */
    @ConfigProperty(name = "batch.clickhouse.batch.flush-interval-ms", defaultValue = "3000")
    long flushIntervalMs;

    /**
     * ClickHouse 저장소
     *
     * 실제로 ClickHouse 데이터베이스에 데이터를 저장하는 역할을 합니다.
     */
    @Inject
    ClickHouseRepository clickHouseRepo;

    /**
     * 측정 도구 (MeterRegistry)
     *
     * 프로그램이 얼마나 잘 작동하는지 숫자로 기록하는 도구입니다.
     */
    @Inject
    MeterRegistry meterRegistry;

    /**
     * 락 (Lock)
     *
     * 여러 스레드가 동시에 버퍼를 수정하지 못하도록 막는 자물쇠입니다.
     *
     * 초등학생 예시:
     * 교실에 공용 노트가 하나 있는데, 두 명이 동시에 쓰면 글씨가 겹칩니다.
     * 그래서 "한 명씩 쓰기"라는 규칙을 만듭니다. → 이게 락(Lock)입니다.
     *
     * ReentrantLock: 다시 들어갈 수 있는 자물쇠
     * (같은 스레드가 여러 번 락을 걸 수 있음)
     */
    private final ReentrantLock lock = new ReentrantLock();

    /**
     * 이벤트 버퍼 (Event Buffer)
     *
     * 처리할 이벤트를 임시로 모아두는 저장소입니다.
     * 마치 우체통에 편지를 모아두는 것과 같습니다.
     */
    private List<FlattenedEvent> eventBuffer;

    /**
     * 오프셋 추적기 (Offset Tracker)
     *
     * 카프카 파티션별로 읽은 마지막 오프셋(위치 번호)을 추적합니다.
     * 기존의 List<Message<?>> messageBuffer를 대체합니다.
     *
     * 초등학생 예시:
     * 여러 권의 책을 동시에 읽을 때, 각 책마다 책갈피를 꽂아두는 것과 같습니다.
     */
    private OffsetTracker offsetTracker;

    /**
     * 대기 중인 오프셋 커밋 (Pending Commit)
     *
     * flush 성공 후 커밋해야 할 오프셋 정보를 저장합니다.
     * EventLogConsumer의 poll 루프에서 이 값을 가져가서 카프카에 커밋합니다.
     *
     * 왜 이렇게 하나요?
     * - KafkaConsumer는 thread-safe하지 않습니다 (여러 스레드에서 동시에 사용 불가)
     * - 타이머 flush는 스케줄러 스레드에서 실행됩니다
     * - 카프카 commitSync()는 consumer 스레드에서만 호출해야 합니다
     * - 그래서 타이머가 오프셋을 여기에 저장하고, consumer 스레드가 가져가서 커밋합니다
     *
     * AtomicReference: 여러 스레드에서 안전하게 값을 읽고 쓸 수 있는 특별한 변수입니다.
     */
    private final AtomicReference<Map<TopicPartition, OffsetAndMetadata>> pendingCommit =
        new AtomicReference<>(null);

    /**
     * 통계 카운터들
     *
     * 각각 다른 종류의 이벤트를 세는 역할을 합니다.
     */
    private Counter flushCounter;          // flush(저장) 성공 횟수
    private Counter flushFailedCounter;    // flush(저장) 실패 횟수
    private Counter commitCounter;         // 오프셋 커밋 준비 횟수
    private Timer flushTimer;              // flush 작업에 걸린 시간 측정기

    /**
     * 초기화 메서드
     *
     * 이 메서드는 ClickHouseBatchService가 생성된 후 자동으로 한 번 실행됩니다.
     * 버퍼를 만들고, 통계 측정 도구를 준비합니다.
     *
     * 초등학생 예시:
     * 학교에 처음 등교하면 사물함을 준비하고, 출석부에 이름을 적는 것과 같습니다.
     */
    @PostConstruct
    void init() {
        // 버퍼를 미리 정해진 크기로 만듭니다
        // ArrayList(maxSize): 처음부터 공간을 확보해서 나중에 자동으로 늘릴 필요가 없습니다
        eventBuffer = new ArrayList<>(maxSize);

        // 오프셋 추적기를 생성합니다
        offsetTracker = new OffsetTracker();

        // 통계 측정 도구들을 준비합니다
        flushCounter = meterRegistry.counter("clickhouse.flush.total");
        flushFailedCounter = meterRegistry.counter("clickhouse.flush.failed");
        commitCounter = meterRegistry.counter("kafka.commit.prepared");
        flushTimer = meterRegistry.timer("clickhouse.flush.duration");

        // 게이지(Gauge): 현재 상태를 계속 측정하는 도구
        // 예: 지금 버퍼에 몇 개의 이벤트가 있는지 실시간으로 확인
        Gauge.builder("clickhouse.buffer.size", this, ClickHouseBatchService::getBufferSize)
            .register(meterRegistry);
        Gauge.builder("clickhouse.buffer.partitions", this, ClickHouseBatchService::getTrackedPartitionCount)
            .register(meterRegistry);

        LOG.infof("ClickHouseBatchService initialized: maxSize=%d, flushInterval=%dms",
            maxSize, flushIntervalMs);
    }

    /**
     * 이벤트 추가 메서드
     *
     * 처리된 이벤트들을 버퍼에 추가합니다.
     * 버퍼가 가득 차면 자동으로 데이터베이스에 저장합니다.
     *
     * 초등학생 예시:
     * 편지를 우체통에 넣는 것과 같습니다.
     * 우체통이 가득 차면 우편배달부가 와서 한꺼번에 가져갑니다.
     *
     * @param events 추가할 이벤트 리스트
     * @param record 카프카 ConsumerRecord (오프셋 추적을 위해 사용)
     */
    public void add(List<FlattenedEvent> events, ConsumerRecord<String, String> record) {
        // flush할 데이터를 담을 변수 (처음엔 null)
        List<FlattenedEvent> toFlush = null;
        OffsetTracker trackerSnapshot = null;

        // 락을 걸어서 다른 스레드가 동시에 버퍼를 수정하지 못하게 합니다
        lock.lock();
        try {
            // 1단계: 버퍼에 이벤트들을 추가합니다
            eventBuffer.addAll(events);

            // 오프셋 추적기에 이 레코드의 위치를 기록합니다
            offsetTracker.track(record);

            // 2단계: 백프레셔(Backpressure) 경고
            // 버퍼가 90% 이상 차면 경고 메시지를 출력합니다
            // 초등학생 예시: 물통에 물이 거의 가득 차면 "조심해요!" 하고 알려주는 것
            if (eventBuffer.size() > maxSize * 0.9) {
                LOG.warnf("Buffer near capacity: %d/%d (%.1f%%) - Partition: %d, Offset: %d",
                    eventBuffer.size(), maxSize, (eventBuffer.size() * 100.0 / maxSize),
                    record.partition(), record.offset());
            }

            // 3단계: 크기 기반 트리거 (Size-based Trigger)
            // 버퍼가 최대 크기에 도달하면 flush를 준비합니다
            if (eventBuffer.size() >= maxSize) {
                // 현재 버퍼의 내용을 복사합니다
                toFlush = new ArrayList<>(eventBuffer);

                // 현재 오프셋 추적기를 스냅샷으로 가져갑니다
                trackerSnapshot = offsetTracker;

                // 새로운 빈 오프셋 추적기로 교체합니다
                offsetTracker = new OffsetTracker();

                // 버퍼를 비웁니다 (다음 이벤트를 받을 준비)
                eventBuffer.clear();
            }
        } finally {
            // 락을 해제합니다 (다른 스레드가 사용할 수 있게)
            // finally: 에러가 나도 반드시 실행되는 블록
            lock.unlock();
        }

        // 4단계: 락 밖에서 flush를 실행합니다
        // 왜 락 밖에서? flush는 시간이 오래 걸리는 작업이므로
        // 락을 오래 잡고 있으면 다른 스레드가 기다려야 합니다.
        if (toFlush != null) {
            doFlush(toFlush, trackerSnapshot);
        }
    }

    /**
     * 타이머 기반 Flush 메서드
     *
     * 일정 시간마다 자동으로 실행되어 버퍼를 비우고 데이터베이스에 저장합니다.
     * 버퍼가 가득 차지 않아도 오래된 데이터를 저장하기 위한 메서드입니다.
     *
     * 초등학생 예시:
     * 우체통이 가득 차지 않아도 매일 오후 3시에 우편배달부가 와서 편지를 가져갑니다.
     * 그래야 편지가 우체통에 너무 오래 머물지 않습니다.
     *
     * @Scheduled: 정해진 시간마다 자동으로 실행되는 메서드임을 나타냅니다
     * every = "{...}ms": 설정 파일에 있는 시간(밀리초)마다 실행
     */
    @Scheduled(every = "{batch.clickhouse.batch.flush-interval-ms}ms")
    void timerFlush() {
        // flush할 데이터를 담을 변수 (처음엔 null)
        List<FlattenedEvent> toFlush = null;
        OffsetTracker trackerSnapshot = null;

        // 락을 걸어서 다른 스레드가 동시에 버퍼를 수정하지 못하게 합니다
        lock.lock();
        try {
            // 버퍼에 데이터가 있는지 확인합니다
            if (!eventBuffer.isEmpty()) {
                // 현재 버퍼의 내용을 복사합니다
                toFlush = new ArrayList<>(eventBuffer);

                // 현재 오프셋 추적기를 스냅샷으로 가져갑니다
                trackerSnapshot = offsetTracker;

                // 새로운 빈 오프셋 추적기로 교체합니다
                offsetTracker = new OffsetTracker();

                // 버퍼를 비웁니다 (다음 이벤트를 받을 준비)
                eventBuffer.clear();

                LOG.debugf("Timer triggered flush: %d events", toFlush.size());
            }
        } finally {
            // 락을 해제합니다 (다른 스레드가 사용할 수 있게)
            lock.unlock();
        }

        // 락 밖에서 flush를 실행합니다
        // (flush는 시간이 오래 걸리므로 락을 빨리 해제해야 함)
        if (toFlush != null) {
            doFlush(toFlush, trackerSnapshot);
        }
    }

    /**
     * Flush를 수행하고 커밋할 오프셋을 준비하는 메서드
     *
     * 이벤트들을 ClickHouse 데이터베이스에 저장하고,
     * 성공하면 커밋할 오프셋 정보를 pendingCommit에 저장합니다.
     *
     * 초등학생 예시:
     * 1. 선생님이 숙제를 받습니다 (ClickHouse에 저장)
     * 2. 숙제를 잘 받았으면 "여기까지 받았어요" 메모를 작성합니다 (pendingCommit 설정)
     * 3. 나중에 반장(consumer 스레드)이 메모를 보고 기록합니다 (commitSync)
     *
     * @param events 저장할 이벤트 리스트
     * @param tracker 커밋할 오프셋 정보를 담고 있는 추적기
     */
    private void doFlush(List<FlattenedEvent> events, OffsetTracker tracker) {
        // Timer로 flush 작업에 걸린 시간을 측정합니다
        flushTimer.record(() -> {
            try {
                // 1단계: ClickHouse 데이터베이스에 배치 삽입 (Batch Insert)
                // 한 번에 여러 개의 이벤트를 저장합니다
                clickHouseRepo.batchInsert(events);

                // 통계: flush 성공 횟수를 1 증가시킵니다
                flushCounter.increment();

                LOG.infof("Flushed %d events to ClickHouse", events.size());

                // 2단계: 커밋할 오프셋을 pendingCommit에 저장합니다
                // 실제 커밋은 EventLogConsumer의 poll 루프에서 수행됩니다
                //
                // accumulateAndGet: 기존 값과 새 값을 합칩니다
                // 왜? 타이머 flush가 여러 번 연속으로 발생할 수 있는데,
                // consumer가 아직 이전 커밋을 가져가지 않았을 수 있습니다.
                // 이 경우 두 커밋 맵을 합쳐서 파티션별 최대 오프셋을 유지합니다.
                Map<TopicPartition, OffsetAndMetadata> commitMap = tracker.buildCommitMap();
                pendingCommit.accumulateAndGet(commitMap, (existing, newMap) -> {
                    if (existing == null) {
                        return newMap;
                    }
                    // 기존 맵과 새 맵을 합칩니다 (파티션별 최대 오프셋 유지)
                    Map<TopicPartition, OffsetAndMetadata> merged = new HashMap<>(existing);
                    newMap.forEach((tp, offset) -> merged.merge(tp, offset,
                        (old, neu) -> old.offset() >= neu.offset() ? old : neu));
                    return merged;
                });

                commitCounter.increment();
                LOG.debugf("Pending commit set for %d partitions", commitMap.size());

            } catch (Exception e) {
                // 3단계: 에러가 발생하면 오프셋을 커밋하지 않습니다
                // 오프셋을 커밋하지 않으면, 카프카가 같은 레코드를 다시 전송합니다
                // 이것이 "at-least-once" (최소 한 번) 보장입니다

                flushFailedCounter.increment();

                LOG.errorf(e, "Flush failed for %d events - offsets will NOT be committed (records will be redelivered)",
                    events.size());
            }
        });
    }

    /**
     * 대기 중인 오프셋 커밋 맵을 가져오고 비웁니다
     *
     * EventLogConsumer의 poll 루프에서 호출됩니다.
     * 이 메서드를 호출하면 pendingCommit의 값을 가져오고 null로 초기화합니다.
     *
     * 초등학생 예시:
     * 선생님이 쪽지함에서 메모를 꺼내 읽는 것과 같습니다.
     * 메모를 꺼내면 쪽지함은 비워집니다.
     *
     * @return 커밋할 오프셋 맵 (없으면 null)
     */
    public Map<TopicPartition, OffsetAndMetadata> drainPendingCommit() {
        return pendingCommit.getAndSet(null);
    }

    /**
     * 버퍼에 남은 데이터를 강제로 flush합니다
     *
     * 종료 시 또는 리밸런싱 시 EventLogConsumer에서 호출됩니다.
     * 버퍼에 남아있는 데이터를 모두 ClickHouse에 저장합니다.
     *
     * 초등학생 예시:
     * 학교가 끝나고 집에 가기 전에, 우체통에 남아있는 편지를 모두 배달하는 것입니다.
     */
    public void forceFlush() {
        List<FlattenedEvent> toFlush = null;
        OffsetTracker trackerSnapshot = null;

        lock.lock();
        try {
            if (!eventBuffer.isEmpty()) {
                LOG.infof("Force flushing %d remaining events", eventBuffer.size());

                toFlush = new ArrayList<>(eventBuffer);
                trackerSnapshot = offsetTracker;
                offsetTracker = new OffsetTracker();
                eventBuffer.clear();
            }
        } finally {
            lock.unlock();
        }

        if (toFlush != null) {
            doFlush(toFlush, trackerSnapshot);
        }
    }

    /**
     * 종료 시 실행되는 메서드
     *
     * 프로그램이 종료되기 전에 자동으로 실행됩니다.
     * 버퍼에 남아있는 데이터를 모두 저장해서 데이터 유실을 방지합니다.
     *
     * 초등학생 예시:
     * 학교가 끝나고 집에 가기 전에, 책상에 남아있는 숙제를 모두 선생님께 제출하는 것입니다.
     * 그래야 숙제를 잃어버리지 않습니다.
     *
     * @PreDestroy: 이 메서드가 종료 전에 자동으로 실행되도록 지정합니다
     */
    @PreDestroy
    void onShutdown() {
        LOG.info("Shutting down ClickHouseBatchService, flushing remaining buffer...");
        forceFlush();
        LOG.info("ClickHouseBatchService shutdown complete");
    }

    /**
     * 현재 이벤트 버퍼 크기 조회 메서드
     *
     * 버퍼에 현재 몇 개의 이벤트가 저장되어 있는지 반환합니다.
     * 이 정보는 모니터링 도구(Gauge)에서 사용됩니다.
     *
     * @return 버퍼에 있는 이벤트 개수
     */
    public int getBufferSize() {
        // 락을 걸어서 안전하게 크기를 확인합니다
        lock.lock();
        try {
            return eventBuffer.size();
        } finally {
            // 항상 락을 해제합니다 (finally 블록)
            lock.unlock();
        }
    }

    /**
     * 현재 추적 중인 파티션 수 조회 메서드
     *
     * 오프셋 추적기가 현재 몇 개의 파티션을 추적 중인지 반환합니다.
     * 이 정보는 모니터링 도구(Gauge)에서 사용됩니다.
     *
     * @return 추적 중인 파티션 수
     */
    public int getTrackedPartitionCount() {
        lock.lock();
        try {
            return offsetTracker.size();
        } finally {
            lock.unlock();
        }
    }
}
