package com.batch.count.kafka.dlq;

import com.batch.count.kafka.config.KafkaConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

/**
 * DLQ 프로듀서 (Dead Letter Queue Producer)
 *
 * 이 클래스는 처리에 실패한 카프카 메시지를 DLQ(Dead Letter Queue) 토픽으로 보내는 역할을 합니다.
 *
 * 초등학생 예시:
 * 학교에서 편지를 정리하는데, 읽을 수 없는 편지가 있으면
 * "읽을 수 없는 편지함"에 따로 모아두는 것과 같습니다.
 * 나중에 선생님이 이 편지들을 확인하고 다시 처리할 수 있습니다.
 *
 * DLQ란?
 * - Dead Letter Queue = "죽은 편지 대기열"
 * - 처리할 수 없는 메시지를 별도로 보관하는 특별한 토픽입니다
 * - 왜 필요한가? 잘못된 메시지 때문에 전체 시스템이 멈추지 않도록 하기 위해서입니다
 *
 * 주요 역할:
 * 1. 실패한 메시지를 DLQ 토픽으로 전송합니다
 * 2. 원본 메시지의 정보(토픽, 파티션, 오프셋, 에러 내용)를 헤더에 포함합니다
 * 3. 전송 실패를 로그에 기록합니다 (전송 실패가 메인 처리를 막지 않습니다)
 * 4. 전송 통계를 기록합니다
 *
 * KafkaProducer는 thread-safe하므로 여러 소비자가 동시에 사용할 수 있습니다.
 */
@ApplicationScoped
public class DlqProducer {

    private static final Logger LOG = Logger.getLogger(DlqProducer.class);

    /**
     * 카프카 설정 빈
     * DLQ Producer를 생성할 때 필요한 설정을 제공합니다
     */
    @Inject
    KafkaConfig kafkaConfig;

    /**
     * 측정 도구
     */
    @Inject
    MeterRegistry meterRegistry;

    /**
     * 카프카 프로듀서
     * DLQ 토픽으로 메시지를 전송하는 역할을 합니다
     * KafkaProducer는 thread-safe하므로 하나의 인스턴스를 공유합니다
     */
    private KafkaProducer<String, String> producer;

    /** DLQ 전송 성공 카운터 */
    private Counter dlqSentCounter;

    /** DLQ 전송 실패 카운터 */
    private Counter dlqSendFailedCounter;

    /**
     * 초기화 메서드
     *
     * DlqProducer가 생성된 후 자동으로 한 번 실행됩니다.
     * KafkaProducer를 생성하고 통계 카운터를 준비합니다.
     */
    @PostConstruct
    void init() {
        // KafkaProducer 생성
        producer = new KafkaProducer<>(kafkaConfig.buildDlqProducerProperties());

        // 통계 카운터 초기화
        dlqSentCounter = meterRegistry.counter("kafka.dlq.sent");
        dlqSendFailedCounter = meterRegistry.counter("kafka.dlq.send.failed");

        LOG.info("DlqProducer initialized");
    }

    /**
     * 실패한 레코드를 DLQ 토픽으로 전송하는 메서드
     *
     * 처리에 실패한 카프카 메시지를 DLQ 토픽으로 보냅니다.
     * 원본 메시지의 정보를 헤더에 포함하여 나중에 원인을 분석할 수 있도록 합니다.
     *
     * 초등학생 예시:
     * 잘못된 편지를 "읽을 수 없는 편지함"에 넣을 때,
     * "어디서 온 편지인지", "왜 읽을 수 없는지" 메모를 붙여두는 것과 같습니다.
     *
     * @param dlqTopic DLQ 토픽 이름 (예: "event_log_dlq")
     * @param originalRecord 원본 ConsumerRecord (실패한 원본 메시지)
     * @param error 발생한 에러 (원인 기록용)
     */
    public void sendToDlq(String dlqTopic, ConsumerRecord<String, String> originalRecord, Throwable error) {
        try {
            // DLQ로 보낼 레코드를 생성합니다
            // 원본 메시지의 키와 값을 그대로 보냅니다
            ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
                dlqTopic,
                originalRecord.key(),
                originalRecord.value()
            );

            // 헤더에 원본 메시지의 정보를 추가합니다
            // 헤더: 편지봉투에 적힌 추가 정보와 같습니다
            Headers headers = dlqRecord.headers();

            // 원본 토픽 이름
            headers.add("dlq-original-topic",
                originalRecord.topic().getBytes(StandardCharsets.UTF_8));

            // 원본 파티션 번호
            headers.add("dlq-original-partition",
                String.valueOf(originalRecord.partition()).getBytes(StandardCharsets.UTF_8));

            // 원본 오프셋 (메시지 위치 번호)
            headers.add("dlq-original-offset",
                String.valueOf(originalRecord.offset()).getBytes(StandardCharsets.UTF_8));

            // 에러 메시지 (왜 실패했는지)
            String errorMessage = error != null ? error.getMessage() : "unknown error";
            headers.add("dlq-error-message",
                errorMessage.getBytes(StandardCharsets.UTF_8));

            // 에러 발생 시간
            headers.add("dlq-timestamp",
                Instant.now().toString().getBytes(StandardCharsets.UTF_8));

            // 비동기로 전송합니다 (전송 완료를 기다리지 않음)
            // 콜백(callback)으로 전송 결과를 처리합니다
            producer.send(dlqRecord, (metadata, sendError) -> {
                if (sendError != null) {
                    // DLQ 전송 자체가 실패한 경우 (매우 드문 경우)
                    dlqSendFailedCounter.increment();
                    LOG.errorf(sendError,
                        "Failed to send record to DLQ: topic=%s, partition=%d, offset=%d",
                        originalRecord.topic(), originalRecord.partition(), originalRecord.offset());
                } else {
                    // DLQ 전송 성공
                    dlqSentCounter.increment();
                    LOG.warnf("Sent failed record to DLQ: %s -> %s (partition=%d, offset=%d), error=%s",
                        originalRecord.topic(), dlqTopic,
                        originalRecord.partition(), originalRecord.offset(), errorMessage);
                }
            });

        } catch (Exception e) {
            // send() 호출 자체가 실패한 경우 (예: 직렬화 에러)
            dlqSendFailedCounter.increment();
            LOG.errorf(e, "Exception while sending to DLQ: topic=%s, partition=%d, offset=%d",
                originalRecord.topic(), originalRecord.partition(), originalRecord.offset());
        }
    }

    /**
     * 종료 메서드
     *
     * 프로그램이 종료되기 전에 KafkaProducer를 안전하게 닫습니다.
     * 아직 전송되지 않은 메시지가 있다면 최대 5초 동안 전송을 기다립니다.
     */
    @PreDestroy
    void shutdown() {
        LOG.info("Shutting down DlqProducer...");
        if (producer != null) {
            // flush(): 아직 전송되지 않은 모든 메시지를 전송합니다
            producer.flush();
            // close(): 프로듀서를 닫습니다 (최대 5초 대기)
            producer.close(Duration.ofSeconds(5));
        }
        LOG.info("DlqProducer shutdown complete");
    }
}
