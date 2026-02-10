package com.batch.count.kafka;

import com.batch.count.clickhouse.ClickHouseReadRepository;
import com.batch.count.kafka.config.KafkaConfig;
import com.batch.count.kafka.dlq.DlqProducer;
import com.batch.count.mariadb.MariaDbRepository;
import com.batch.count.model.AggregatedCount;
import com.batch.count.model.CloseMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 종료 이벤트 소비자 (Close Event Consumer)
 *
 * 이 클래스는 카프카에서 "종료" 메시지를 받아서 처리하는 역할을 합니다.
 * 순수 Apache Kafka Consumer API를 사용하여 메시지를 배치로 가져옵니다.
 *
 * 초등학생 예시:
 * "이제 이 작업이 끝났어요"라는 신호를 받으면, 그동안 모았던 정보를
 * 최종 결과로 만들어서 저장하는 것과 같습니다.
 *
 * 주요 역할:
 * 1. 전용 스레드에서 카프카를 계속 폴링(polling)합니다
 * 2. 받은 메시지를 JSON 형식에서 자바 객체로 변환합니다
 * 3. 메시지가 올바른지 검사합니다 (유효성 검증)
 * 4. ClickHouse 데이터베이스에서 해당 a_id의 최종 집계 결과를 가져옵니다
 * 5. 가져온 결과를 MariaDB 데이터베이스에 저장합니다 (동기화)
 * 6. 배치 처리 완료 후 즉시 오프셋을 커밋합니다
 * 7. 처리 실패한 메시지를 DLQ로 전송합니다
 *
 * EventLogConsumer와의 차이점:
 * - EventLogConsumer: 지연 커밋 (ClickHouse 저장 성공 후 커밋)
 * - CloseEventConsumer: 즉시 커밋 (각 배치 처리 완료 후 바로 커밋)
 * - 왜? CloseEvent는 ClickHouseBatchService를 사용하지 않고 직접 DB 조회/저장하므로
 */
@ApplicationScoped
public class CloseEventConsumer {

    private static final Logger LOG = Logger.getLogger(CloseEventConsumer.class);

    /**
     * 카프카 설정 빈
     * KafkaConsumer를 생성할 때 필요한 설정을 제공합니다.
     */
    @Inject
    KafkaConfig kafkaConfig;

    /**
     * DLQ 프로듀서
     * 처리에 실패한 메시지를 Dead Letter Queue 토픽으로 전송합니다.
     */
    @Inject
    DlqProducer dlqProducer;

    /**
     * ClickHouse 읽기 저장소
     * ClickHouse 데이터베이스에서 데이터를 읽어오는 역할을 합니다.
     */
    @Inject
    ClickHouseReadRepository clickHouseRepo;

    /**
     * MariaDB 저장소
     * MariaDB 데이터베이스에 데이터를 저장하거나 업데이트하는 역할을 합니다.
     */
    @Inject
    MariaDbRepository mariaDbRepo;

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
    private Counter consumedCounter;    // 받은 종료 메시지 개수
    private Counter syncedCounter;      // MariaDB에 성공적으로 저장된 개수
    private Counter notFoundCounter;    // ClickHouse에서 데이터를 찾지 못한 개수
    private Counter errorCounter;       // 에러가 발생한 개수
    private Counter commitCounter;      // 오프셋 커밋 성공 개수

    /**
     * 초기화 메서드
     *
     * CloseEventConsumer가 생성된 후 자동으로 한 번 실행됩니다.
     * KafkaConsumer를 생성하고, 토픽을 구독하고, poll 루프 스레드를 시작합니다.
     */
    @PostConstruct
    void init() {
        // 통계 카운터를 생성합니다
        consumedCounter = meterRegistry.counter("kafka.close.consumed");
        syncedCounter = meterRegistry.counter("kafka.close.synced");
        notFoundCounter = meterRegistry.counter("kafka.close.notfound");
        errorCounter = meterRegistry.counter("kafka.close.error");
        commitCounter = meterRegistry.counter("kafka.close.commit.success");

        // 설정값을 캐시합니다
        dlqTopic = kafkaConfig.getCloseEventDlqTopic();
        pollTimeoutMs = kafkaConfig.getCloseEventPollTimeoutMs();

        // KafkaConsumer를 생성합니다
        consumer = new KafkaConsumer<>(kafkaConfig.buildCloseEventConsumerProperties());

        // 토픽을 구독합니다
        consumer.subscribe(Collections.singletonList(kafkaConfig.getCloseEventTopic()));

        // poll 루프를 시작합니다
        running.set(true);

        // 전용 데몬 스레드를 생성합니다
        executorService = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "close-event-consumer");
            t.setDaemon(true);
            return t;
        });

        // poll 루프를 스레드에서 실행합니다
        executorService.submit(this::pollLoop);

        LOG.info("CloseEventConsumer initialized and poll loop started");
    }

    /**
     * 폴링 루프 (Poll Loop)
     *
     * 이 메서드는 전용 스레드에서 계속 실행되며 카프카에서 종료 메시지를 가져옵니다.
     *
     * 초등학생 예시:
     * 편지함 앞에서 계속 기다리면서:
     * 1. "혹시 종료 편지 있나요?" 하고 확인합니다 (poll)
     * 2. 편지가 있으면 가져와서 읽고 처리합니다 (레코드 처리)
     * 3. 모든 편지를 읽은 후 "여기까지 읽었어요" 표시를 합니다 (commitSync)
     * 4. 다시 1번으로 돌아갑니다
     */
    private void pollLoop() {
        try {
            while (running.get()) {
                try {
                    // 1단계: 카프카에서 메시지를 가져옵니다 (poll)
                    ConsumerRecords<String, String> records = consumer.poll(
                        Duration.ofMillis(pollTimeoutMs));

                    // 메시지가 없으면 다음 반복으로 넘어갑니다
                    if (records.isEmpty()) {
                        continue;
                    }

                    LOG.infof("Processing batch of %d close records", records.count());

                    // 2단계: 각 레코드를 순회하면서 처리합니다
                    for (ConsumerRecord<String, String> record : records) {
                        processRecord(record);
                    }

                    // 3단계: 배치 처리 완료 후 오프셋을 즉시 커밋합니다
                    // commitSync: 카프카에 "여기까지 처리했어요"라고 알려줍니다
                    // EventLogConsumer와 달리 여기서는 즉시 커밋합니다
                    // (ClickHouseBatchService를 거치지 않으므로)
                    try {
                        consumer.commitSync(Duration.ofSeconds(5));
                        commitCounter.increment();
                        LOG.debugf("Committed offsets for %d close records", records.count());
                    } catch (Exception e) {
                        LOG.error("Failed to commit offsets for close consumer", e);
                    }

                } catch (WakeupException e) {
                    // consumer.wakeup()이 호출됨 → 정상 종료 시그널
                    if (running.get()) {
                        LOG.error("Unexpected WakeupException", e);
                    }
                } catch (Exception e) {
                    LOG.errorf(e, "Error in close-event consumer poll loop");
                    // 짧은 대기 후 재시도 (무한 고속 루프 방지)
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        } finally {
            LOG.info("Close-event consumer poll loop exited");
        }
    }

    /**
     * 개별 레코드를 처리하는 메서드
     *
     * 하나의 카프카 종료 레코드를 받아서:
     * 1. JSON 파싱
     * 2. 유효성 검증
     * 3. ClickHouse에서 집계 결과 조회
     * 4. MariaDB에 결과 저장
     *
     * @param record 처리할 카프카 레코드
     */
    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            // 통계: 받은 종료 메시지 개수를 1 증가시킵니다
            consumedCounter.increment();

            // 1단계: JSON 문자열을 CloseMessage 객체로 변환합니다
            // 예: "{\"a_id\":\"A123\"}" → CloseMessage 객체
            CloseMessage closeMsg = objectMapper.readValue(record.value(), CloseMessage.class);

            // 2단계: 메시지가 올바른 형식인지 검증합니다
            // a_id가 존재하고 비어있지 않은지 확인합니다
            if (!closeMsg.isValid()) {
                LOG.warnf("Invalid close event: %s", record.value());
                dlqProducer.sendToDlq(dlqTopic, record,
                    new IllegalArgumentException("Invalid close event: missing a_id"));
                return;
            }

            // a_id를 가져옵니다
            String aId = closeMsg.aId();
            LOG.infof("Received close event for a_id: %s", aId);

            // 3단계: ClickHouse 데이터베이스에서 최종 집계 결과를 가져옵니다
            // 예: a_id="A123"인 이벤트의 고유한 b_id 개수를 조회합니다
            Optional<AggregatedCount> count = clickHouseRepo.fetchByAId(aId);

            // 집계 결과가 있는지 확인합니다
            if (count.isPresent()) {
                // 4단계: MariaDB 데이터베이스에 최종 결과를 저장합니다
                // 이미 같은 a_id가 있으면 업데이트하고, 없으면 새로 추가합니다
                mariaDbRepo.upsertSingle(count.get());

                // 통계: 성공적으로 동기화된 개수를 1 증가시킵니다
                syncedCounter.increment();

                LOG.infof("Closed a_id: %s, final count: %d",
                    aId, count.get().distinctBCount());
            } else {
                // ClickHouse에서 데이터를 찾지 못한 경우
                // (아직 데이터가 저장되지 않았거나, 잘못된 a_id인 경우)
                notFoundCounter.increment();
                LOG.warnf("No aggregated data found for closed a_id: %s", aId);
            }

        } catch (Exception e) {
            // 개별 레코드 처리 중 에러가 발생하면 기록하고 DLQ로 전송합니다
            errorCounter.increment();
            LOG.errorf(e, "Failed to process close record: partition=%d, offset=%d",
                record.partition(), record.offset());
            dlqProducer.sendToDlq(dlqTopic, record, e);
        }
    }

    /**
     * 종료 메서드
     *
     * 프로그램이 종료되기 전에 자동으로 실행됩니다.
     * poll 루프를 안전하게 멈추고 KafkaConsumer를 닫습니다.
     *
     * 초등학생 예시:
     * 학교가 끝나면:
     * 1. "이제 그만 편지 받을게요" 신호를 보냅니다
     * 2. 편지 읽던 친구가 마무리할 때까지 기다립니다
     * 3. 편지함을 닫습니다
     */
    @PreDestroy
    void shutdown() {
        LOG.info("Shutting down CloseEventConsumer...");

        // 1단계: poll 루프를 멈춥니다
        running.set(false);

        // consumer.wakeup(): poll()이 블로킹 중이면 WakeupException을 발생시킵니다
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

        // 3단계: KafkaConsumer를 닫습니다
        if (consumer != null) {
            consumer.close(Duration.ofSeconds(5));
        }

        LOG.info("CloseEventConsumer shutdown complete");
    }
}
