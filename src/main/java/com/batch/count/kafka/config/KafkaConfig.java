package com.batch.count.kafka.config;

import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.util.Properties;

/**
 * 카프카 설정 빈 (Kafka Config Bean)
 *
 * 이 클래스는 카프카 Consumer와 Producer를 생성할 때 필요한 설정(Properties)을 만들어줍니다.
 *
 * 초등학생 예시:
 * 피자를 주문할 때 "주소, 전화번호, 메뉴"를 적은 주문서가 필요합니다.
 * 이 클래스는 카프카에 연결할 때 필요한 "주문서"를 만들어주는 역할입니다.
 *
 * 주요 역할:
 * 1. application.properties 파일에서 카프카 관련 설정을 읽어옵니다
 * 2. EventLogConsumer용 설정을 만들어줍니다
 * 3. CloseEventConsumer용 설정을 만들어줍니다
 * 4. DLQ Producer용 설정을 만들어줍니다
 * 5. 토픽 이름, DLQ 토픽 이름 등을 제공합니다
 */
@ApplicationScoped
public class KafkaConfig {

    private static final Logger LOG = Logger.getLogger(KafkaConfig.class);

    // ============================================================
    // 공통 설정 (Common)
    // ============================================================

    /**
     * 카프카 브로커 서버 주소
     * 예: "localhost:9092" 또는 "server1:9092,server2:9092"
     */
    @ConfigProperty(name = "kafka.bootstrap.servers")
    String bootstrapServers;

    // ============================================================
    // Event Log Consumer 설정
    // ============================================================

    /** 이벤트 로그 토픽 이름 */
    @ConfigProperty(name = "kafka.consumer.event-log.topic")
    String eventLogTopic;

    /** 이벤트 로그 컨슈머 그룹 ID */
    @ConfigProperty(name = "kafka.consumer.event-log.group-id")
    String eventLogGroupId;

    /** poll() 한 번에 가져올 최대 레코드 수 */
    @ConfigProperty(name = "kafka.consumer.event-log.max-poll-records", defaultValue = "500")
    int eventLogMaxPollRecords;

    /** poll() 호출 사이의 최대 허용 시간 (밀리초) */
    @ConfigProperty(name = "kafka.consumer.event-log.max-poll-interval-ms", defaultValue = "300000")
    int eventLogMaxPollIntervalMs;

    /** 세션 타임아웃 (밀리초) */
    @ConfigProperty(name = "kafka.consumer.event-log.session-timeout-ms", defaultValue = "45000")
    int eventLogSessionTimeoutMs;

    /** 하트비트 주기 (밀리초) */
    @ConfigProperty(name = "kafka.consumer.event-log.heartbeat-interval-ms", defaultValue = "10000")
    int eventLogHeartbeatIntervalMs;

    /** 시작 오프셋 (earliest/latest) */
    @ConfigProperty(name = "kafka.consumer.event-log.auto-offset-reset", defaultValue = "earliest")
    String eventLogAutoOffsetReset;

    /** DLQ 토픽 이름 */
    @ConfigProperty(name = "kafka.consumer.event-log.dlq-topic", defaultValue = "event_log_dlq")
    String eventLogDlqTopic;

    /** poll() 타임아웃 (밀리초) */
    @ConfigProperty(name = "kafka.consumer.event-log.poll-timeout-ms", defaultValue = "1000")
    long eventLogPollTimeoutMs;

    // ============================================================
    // Close Event Consumer 설정
    // ============================================================

    /** 종료 이벤트 토픽 이름 */
    @ConfigProperty(name = "kafka.consumer.close-event.topic")
    String closeEventTopic;

    /** 종료 이벤트 컨슈머 그룹 ID */
    @ConfigProperty(name = "kafka.consumer.close-event.group-id")
    String closeEventGroupId;

    /** poll() 한 번에 가져올 최대 레코드 수 */
    @ConfigProperty(name = "kafka.consumer.close-event.max-poll-records", defaultValue = "100")
    int closeEventMaxPollRecords;

    /** 시작 오프셋 */
    @ConfigProperty(name = "kafka.consumer.close-event.auto-offset-reset", defaultValue = "earliest")
    String closeEventAutoOffsetReset;

    /** DLQ 토픽 이름 */
    @ConfigProperty(name = "kafka.consumer.close-event.dlq-topic", defaultValue = "close_dlq")
    String closeEventDlqTopic;

    /** poll() 타임아웃 (밀리초) */
    @ConfigProperty(name = "kafka.consumer.close-event.poll-timeout-ms", defaultValue = "1000")
    long closeEventPollTimeoutMs;

    // ============================================================
    // Properties 빌더 메서드들
    // ============================================================

    /**
     * EventLogConsumer용 카프카 설정을 만듭니다.
     *
     * 이 메서드가 반환하는 Properties 객체는 KafkaConsumer를 생성할 때 사용됩니다.
     * Properties는 자바에서 "설정 정보의 모음"을 나타내는 클래스입니다.
     *
     * @return KafkaConsumer 생성에 필요한 설정 객체
     */
    public Properties buildEventLogConsumerProperties() {
        Properties props = new Properties();

        // 공통 설정
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        // 수동 오프셋 커밋 (자동 커밋 비활성화)
        // false로 설정하면 우리가 직접 "여기까지 읽었어요"라고 알려줘야 합니다
        props.put("enable.auto.commit", "false");

        // Event Log Consumer 전용 설정
        props.put("group.id", eventLogGroupId);
        props.put("max.poll.records", String.valueOf(eventLogMaxPollRecords));
        props.put("max.poll.interval.ms", String.valueOf(eventLogMaxPollIntervalMs));
        props.put("session.timeout.ms", String.valueOf(eventLogSessionTimeoutMs));
        props.put("heartbeat.interval.ms", String.valueOf(eventLogHeartbeatIntervalMs));
        props.put("auto.offset.reset", eventLogAutoOffsetReset);

        LOG.infof("Built EventLog consumer properties: group=%s, maxPoll=%d",
            eventLogGroupId, eventLogMaxPollRecords);

        return props;
    }

    /**
     * CloseEventConsumer용 카프카 설정을 만듭니다.
     *
     * @return KafkaConsumer 생성에 필요한 설정 객체
     */
    public Properties buildCloseEventConsumerProperties() {
        Properties props = new Properties();

        // 공통 설정
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        // 수동 오프셋 커밋
        props.put("enable.auto.commit", "false");

        // Close Event Consumer 전용 설정
        props.put("group.id", closeEventGroupId);
        props.put("max.poll.records", String.valueOf(closeEventMaxPollRecords));
        props.put("auto.offset.reset", closeEventAutoOffsetReset);

        LOG.infof("Built CloseEvent consumer properties: group=%s, maxPoll=%d",
            closeEventGroupId, closeEventMaxPollRecords);

        return props;
    }

    /**
     * DLQ Producer용 카프카 설정을 만듭니다.
     *
     * DLQ(Dead Letter Queue) Producer는 처리에 실패한 메시지를
     * 별도의 토픽으로 보내는 역할을 합니다.
     *
     * @return KafkaProducer 생성에 필요한 설정 객체
     */
    public Properties buildDlqProducerProperties() {
        Properties props = new Properties();

        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        // acks=all: 모든 복제본이 메시지를 받았는지 확인합니다 (가장 안전한 설정)
        props.put("acks", "all");

        return props;
    }

    // ============================================================
    // Getter 메서드들
    // ============================================================

    /** 이벤트 로그 토픽 이름을 반환합니다 */
    public String getEventLogTopic() {
        return eventLogTopic;
    }

    /** 이벤트 로그 DLQ 토픽 이름을 반환합니다 */
    public String getEventLogDlqTopic() {
        return eventLogDlqTopic;
    }

    /** 이벤트 로그 poll() 타임아웃을 반환합니다 (밀리초) */
    public long getEventLogPollTimeoutMs() {
        return eventLogPollTimeoutMs;
    }

    /** 종료 이벤트 토픽 이름을 반환합니다 */
    public String getCloseEventTopic() {
        return closeEventTopic;
    }

    /** 종료 이벤트 DLQ 토픽 이름을 반환합니다 */
    public String getCloseEventDlqTopic() {
        return closeEventDlqTopic;
    }

    /** 종료 이벤트 poll() 타임아웃을 반환합니다 (밀리초) */
    public long getCloseEventPollTimeoutMs() {
        return closeEventPollTimeoutMs;
    }
}
