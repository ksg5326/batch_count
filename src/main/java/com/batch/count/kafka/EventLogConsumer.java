package com.batch.count.kafka;

import com.batch.count.clickhouse.ClickHouseBatchService;
import com.batch.count.kafka.config.KafkaConfig;
import com.batch.count.kafka.dlq.DlqProducer;
import com.batch.count.model.EventLogMessage;
import com.batch.count.model.FlattenedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 이벤트 로그 소비자 (Event Log Consumer)
 *
 * 이 클래스는 카프카(Kafka)에서 이벤트 메시지를 받아서 처리하는 역할을 합니다.
 * 순수 Apache Kafka Consumer API를 사용하여 메시지를 배치로 가져옵니다.
 *
 * 초등학생 예시:
 * 마치 편지함에서 여러 편지를 한꺼번에 꺼내서 읽는 것과 같습니다.
 * - 편지함(카프카)에서 편지들(메시지)을 한 번에 여러 장 꺼냅니다 (poll)
 * - 각 편지를 읽고 정리합니다 (파싱, 유효성 검증, 평탄화)
 * - 정리된 내용을 모아서 보관함(ClickHouse)에 넣습니다 (배치 서비스)
 * - 잘못된 편지는 따로 보관합니다 (DLQ)
 *
 * 주요 역할:
 * 1. 전용 스레드에서 카프카를 계속 폴링(polling)합니다
 * 2. 받은 메시지를 JSON 형식에서 자바 객체로 변환합니다
 * 3. 메시지가 올바른지 검사합니다 (유효성 검증)
 * 4. 하나의 이벤트 안에 있는 여러 b_id를 각각 분리합니다 (평탄화)
 * 5. 처리된 데이터를 ClickHouse 배치 서비스로 전달합니다
 * 6. 배치 서비스가 flush한 후 오프셋을 커밋합니다 (지연 커밋)
 * 7. 처리 실패한 메시지를 DLQ로 전송합니다
 *
 * 오프셋 커밋 흐름 (지연 커밋 패턴):
 * - 이 consumer는 메시지를 받으면 바로 커밋하지 않습니다
 * - 대신 ClickHouseBatchService가 데이터베이스에 저장 성공 후 pendingCommit을 설정합니다
 * - 이 consumer의 poll 루프가 pendingCommit을 가져가서 카프카에 커밋합니다
 * - 이렇게 하면 데이터가 확실히 저장된 후에만 커밋됩니다 (데이터 유실 방지)
 */
@ApplicationScoped
public class EventLogConsumer {

    private static final Logger LOG = Logger.getLogger(EventLogConsumer.class);

    /**
     * 카프카 설정 빈
     * KafkaConsumer를 생성할 때 필요한 설정을 제공합니다.
     */
    @Inject
    KafkaConfig kafkaConfig;

    /**
     * ClickHouse 배치 서비스
     * 처리된 이벤트를 모아서 ClickHouse 데이터베이스에 저장하는 서비스입니다.
     */
    @Inject
    ClickHouseBatchService batchService;

    /**
     * DLQ 프로듀서
     * 처리에 실패한 메시지를 Dead Letter Queue 토픽으로 전송합니다.
     */
    @Inject
    DlqProducer dlqProducer;

    /**
     * JSON 변환기 (ObjectMapper)
     * 문자열 형태의 JSON을 자바 객체로 바꾸거나,
     * 자바 객체를 JSON 문자열로 바꿀 때 사용합니다.
     */
    @Inject
    ObjectMapper objectMapper;

    /**
     * 측정 도구 (MeterRegistry)
     * 프로그램이 얼마나 잘 작동하는지 숫자로 기록하는 도구입니다.
     */
    @Inject
    MeterRegistry meterRegistry;

    /**
     * 카프카 컨슈머
     * 카프카 브로커에서 메시지를 가져오는 역할을 합니다.
     * 주의: KafkaConsumer는 thread-safe하지 않으므로 전용 스레드에서만 사용합니다.
     */
    private KafkaConsumer<String, String> consumer;

    /**
     * 실행 관리 스레드 풀
     * poll 루프를 실행할 전용 스레드를 관리합니다.
     */
    private ExecutorService executorService;

    /**
     * 실행 상태 플래그
     * true면 poll 루프가 계속 실행되고, false면 종료됩니다.
     * AtomicBoolean: 여러 스레드에서 안전하게 읽고 쓸 수 있는 boolean입니다.
     */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /** DLQ 토픽 이름 (캐시) */
    private String dlqTopic;

    /** poll() 타임아웃 (밀리초) */
    private long pollTimeoutMs;

    /**
     * 통계 카운터들
     */
    private Counter consumedCounter;          // 받은 메시지 개수
    private Counter validationErrorCounter;   // 유효성 검증 실패 개수
    private Counter parseErrorCounter;        // 파싱(변환) 실패 개수
    private Counter flattenedCounter;         // 평탄화된 이벤트 개수
    private Counter commitCounter;            // 오프셋 커밋 성공 개수

    /**
     * 초기화 메서드
     *
     * EventLogConsumer가 생성된 후 자동으로 한 번 실행됩니다.
     * KafkaConsumer를 생성하고, 토픽을 구독하고, poll 루프 스레드를 시작합니다.
     *
     * 초등학생 예시:
     * 학교에 처음 등교하면:
     * 1. 사물함을 준비하고 (consumer 생성)
     * 2. "이 편지함을 담당합니다"라고 등록하고 (토픽 구독)
     * 3. 편지를 꺼내는 일을 시작합니다 (poll 루프 시작)
     */
    @PostConstruct
    void init() {
        // 통계 카운터를 생성합니다
        consumedCounter = meterRegistry.counter("kafka.events.consumed");
        validationErrorCounter = meterRegistry.counter("kafka.events.validation.error");
        parseErrorCounter = meterRegistry.counter("kafka.events.parse.error");
        flattenedCounter = meterRegistry.counter("kafka.events.flattened");
        commitCounter = meterRegistry.counter("kafka.events.commit.success");

        // 설정값을 캐시합니다
        dlqTopic = kafkaConfig.getEventLogDlqTopic();
        pollTimeoutMs = kafkaConfig.getEventLogPollTimeoutMs();

        // KafkaConsumer를 생성합니다
        consumer = new KafkaConsumer<>(kafkaConfig.buildEventLogConsumerProperties());

        // 토픽을 구독합니다 (ConsumerRebalanceListener 포함)
        // ConsumerRebalanceListener: 파티션이 재배정될 때 호출되는 리스너
        // 왜 필요한가? 리밸런싱 전에 아직 커밋하지 않은 오프셋을 커밋해야 합니다.
        consumer.subscribe(
            Collections.singletonList(kafkaConfig.getEventLogTopic()),
            new ConsumerRebalanceListener() {

                /**
                 * 파티션이 해제될 때 호출됩니다 (리밸런싱 시작)
                 *
                 * 초등학생 예시:
                 * 반이 바뀔 때, 기존 반의 숙제를 모두 제출하고 가는 것과 같습니다.
                 *
                 * @param partitions 해제되는 파티션 목록
                 */
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    LOG.infof("Partitions revoked: %s, forcing flush and commit", partitions);

                    // 버퍼에 남은 데이터를 강제로 flush합니다
                    batchService.forceFlush();

                    // 대기 중인 오프셋을 가져와서 커밋합니다
                    Map<TopicPartition, OffsetAndMetadata> toCommit = batchService.drainPendingCommit();
                    if (toCommit != null && !toCommit.isEmpty()) {
                        try {
                            consumer.commitSync(toCommit);
                            LOG.infof("Committed offsets before rebalance: %s", toCommit);
                        } catch (Exception e) {
                            LOG.error("Failed to commit offsets before rebalance", e);
                        }
                    }
                }

                /**
                 * 새 파티션이 배정될 때 호출됩니다 (리밸런싱 완료)
                 *
                 * @param partitions 새로 배정된 파티션 목록
                 */
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    LOG.infof("Partitions assigned: %s", partitions);
                }
            }
        );

        // poll 루프를 시작합니다
        running.set(true);

        // 전용 데몬 스레드를 생성합니다
        // 데몬 스레드: 메인 프로그램이 종료되면 자동으로 종료되는 스레드
        executorService = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "event-log-consumer");
            t.setDaemon(true);
            return t;
        });

        // poll 루프를 스레드에서 실행합니다
        executorService.submit(this::pollLoop);

        LOG.info("EventLogConsumer initialized and poll loop started");
    }

    /**
     * 폴링 루프 (Poll Loop)
     *
     * 이 메서드는 전용 스레드에서 계속 실행되며 카프카에서 메시지를 가져옵니다.
     *
     * 초등학생 예시:
     * 편지함 앞에서 계속 기다리면서:
     * 1. "혹시 편지 있나요?" 하고 확인합니다 (poll)
     * 2. 편지가 있으면 가져와서 읽습니다 (레코드 처리)
     * 3. 읽기 전에 이전에 처리한 편지의 책갈피를 업데이트합니다 (커밋)
     * 4. 다시 1번으로 돌아갑니다
     *
     * while(running) 루프는 running이 false가 될 때까지 계속 반복됩니다.
     */
    private void pollLoop() {
        try {
            while (running.get()) {
                try {
                    // 1단계: 대기 중인 오프셋을 커밋합니다 (지연 커밋)
                    // ClickHouseBatchService가 flush 성공 후 설정한 오프셋을 가져옵니다
                    commitPendingOffsets();

                    // 2단계: 카프카에서 메시지를 가져옵니다 (poll)
                    // poll(Duration): 지정된 시간 동안 메시지를 기다립니다
                    // 메시지가 있으면 바로 반환, 없으면 타임아웃까지 대기
                    ConsumerRecords<String, String> records = consumer.poll(
                        Duration.ofMillis(pollTimeoutMs));

                    // 메시지가 없으면 다음 반복으로 넘어갑니다
                    if (records.isEmpty()) {
                        continue;
                    }

                    LOG.infof("Processing batch of %d records", records.count());

                    // 3단계: 각 레코드를 순회하면서 처리합니다
                    for (ConsumerRecord<String, String> record : records) {
                        processRecord(record);
                    }

                } catch (WakeupException e) {
                    // consumer.wakeup()이 호출됨 → 정상 종료 시그널
                    // running이 false면 정상 종료, true면 비정상
                    if (running.get()) {
                        LOG.error("Unexpected WakeupException", e);
                    }
                } catch (Exception e) {
                    LOG.errorf(e, "Error in event-log consumer poll loop");
                    // 짧은 대기 후 재시도 (무한 고속 루프 방지)
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        } finally {
            LOG.info("Event-log consumer poll loop exited");
        }
    }

    /**
     * 대기 중인 오프셋을 카프카에 커밋하는 메서드
     *
     * ClickHouseBatchService가 flush 성공 후 설정한 pendingCommit을 가져와서
     * 카프카에 "여기까지 처리했어요"라고 알려줍니다.
     *
     * 초등학생 예시:
     * 숙제 제출함에서 메모를 꺼내서 출석부에 기록하는 것과 같습니다.
     */
    private void commitPendingOffsets() {
        Map<TopicPartition, OffsetAndMetadata> toCommit = batchService.drainPendingCommit();
        if (toCommit != null && !toCommit.isEmpty()) {
            try {
                // commitSync: 카프카에 오프셋을 동기적으로 커밋합니다
                // 커밋이 완료될 때까지 기다립니다
                consumer.commitSync(toCommit, Duration.ofSeconds(5));
                commitCounter.increment();
                LOG.debugf("Committed offsets for %d partitions", toCommit.size());
            } catch (Exception e) {
                LOG.errorf(e, "Failed to commit offsets: %s", toCommit);
            }
        }
    }

    /**
     * 개별 레코드를 처리하는 메서드
     *
     * 하나의 카프카 레코드를 받아서:
     * 1. JSON 파싱
     * 2. 유효성 검증
     * 3. 평탄화 (b_ids를 각각 분리)
     * 4. 배치 서비스에 추가
     *
     * @param record 처리할 카프카 레코드
     */
    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            // 통계: 받은 메시지 개수를 1 증가시킵니다
            consumedCounter.increment();

            // 1단계: JSON 문자열을 EventLogMessage 객체로 변환합니다
            // 예: "{\"a_id\":\"A123\", \"b_id\":[\"B1\",\"B2\"]}" → EventLogMessage 객체
            EventLogMessage event = objectMapper.readValue(record.value(), EventLogMessage.class);

            // 2단계: 메시지가 올바른 형식인지 검증합니다
            // a_id와 b_ids가 모두 존재하고 비어있지 않은지 확인합니다
            if (!event.isValid()) {
                validationErrorCounter.increment();
                LOG.warnf("Invalid event: %s", record.value());
                dlqProducer.sendToDlq(dlqTopic, record,
                    new IllegalArgumentException("Invalid event: missing a_id or b_ids"));
                return;
            }

            // 3단계: 평탄화 (Flattening)
            // 하나의 이벤트에 여러 b_id가 있을 수 있습니다.
            // 예: a_id="A1", b_ids=["B1", "B2", "B3"]
            // → FlattenedEvent("A1", "B1", 시간)
            // → FlattenedEvent("A1", "B2", 시간)
            // → FlattenedEvent("A1", "B3", 시간)

            // 미리 크기를 알 수 있으므로 ArrayList를 적절한 크기로 생성합니다
            // 이렇게 하면 리스트가 자동으로 크기를 늘릴 필요가 없어서 더 빠릅니다
            List<FlattenedEvent> flattened = new ArrayList<>(event.bIds().size());

            // 현재 시간을 한 번만 가져옵니다 (성능 최적화)
            Instant now = Instant.now();

            // 각 b_id에 대해 FlattenedEvent를 만듭니다
            // for 루프를 사용하면 stream보다 빠르고 메모리를 덜 사용합니다
            for (String bId : event.bIds()) {
                // null이거나 빈 문자열이면 건너뜁니다
                if (bId != null && !bId.isBlank()) {
                    flattened.add(new FlattenedEvent(event.aId(), bId, now));
                }
            }

            // 만약 유효한 b_id가 하나도 없다면 DLQ로 전송합니다
            if (flattened.isEmpty()) {
                validationErrorCounter.increment();
                LOG.warnf("No valid b_ids in event: %s", record.value());
                dlqProducer.sendToDlq(dlqTopic, record,
                    new IllegalArgumentException("No valid b_ids"));
                return;
            }

            // 통계: 평탄화된 이벤트 개수를 기록합니다
            flattenedCounter.increment(flattened.size());
            LOG.debugf("Flattened event: a_id=%s, b_id_count=%d", event.aId(), flattened.size());

            // 4단계: 처리된 데이터를 배치 서비스에 추가합니다
            // 오프셋 추적을 위해 record도 함께 전달합니다
            // 주의: 여기서 바로 커밋하지 않습니다!
            // BatchService가 나중에 데이터베이스에 성공적으로 저장한 후에 커밋합니다
            batchService.add(flattened, record);

        } catch (Exception e) {
            // 개별 레코드 처리 중 에러가 발생하면 기록하고 DLQ로 전송합니다
            parseErrorCounter.increment();
            LOG.errorf(e, "Failed to process record: topic=%s, partition=%d, offset=%d",
                record.topic(), record.partition(), record.offset());
            dlqProducer.sendToDlq(dlqTopic, record, e);
        }
    }

    /**
     * 종료 메서드
     *
     * 프로그램이 종료되기 전에 자동으로 실행됩니다.
     * poll 루프를 안전하게 멈추고, 남은 데이터를 flush하고, 최종 오프셋을 커밋합니다.
     *
     * 초등학생 예시:
     * 학교가 끝나면:
     * 1. "이제 그만 편지 받을게요" 신호를 보냅니다 (running=false + wakeup)
     * 2. 편지 읽던 친구가 마무리할 때까지 기다립니다 (스레드 종료 대기)
     * 3. 아직 제출 안 한 숙제를 모두 제출합니다 (forceFlush)
     * 4. 마지막 출석부 기록을 합니다 (최종 commitSync)
     * 5. 편지함을 닫습니다 (consumer.close)
     */
    @PreDestroy
    void shutdown() {
        LOG.info("Shutting down EventLogConsumer...");

        // 1단계: poll 루프를 멈춥니다
        running.set(false);

        // consumer.wakeup(): poll()이 블로킹 중이면 WakeupException을 발생시켜 빠져나오게 합니다
        // wakeup()은 KafkaConsumer에서 유일하게 다른 스레드에서 호출할 수 있는 메서드입니다
        if (consumer != null) {
            consumer.wakeup();
        }

        // 2단계: poll 루프 스레드가 종료될 때까지 기다립니다 (최대 10초)
        if (executorService != null) {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        // 3단계: 남은 데이터를 강제로 flush합니다
        batchService.forceFlush();

        // 4단계: 최종 오프셋을 커밋합니다
        if (consumer != null) {
            Map<TopicPartition, OffsetAndMetadata> finalCommit = batchService.drainPendingCommit();
            if (finalCommit != null && !finalCommit.isEmpty()) {
                try {
                    consumer.commitSync(finalCommit, Duration.ofSeconds(5));
                    LOG.infof("Final offset commit: %s", finalCommit);
                } catch (Exception e) {
                    LOG.error("Failed to commit final offsets", e);
                }
            }

            // 5단계: KafkaConsumer를 닫습니다
            consumer.close(Duration.ofSeconds(5));
        }

        LOG.info("EventLogConsumer shutdown complete");
    }
}
