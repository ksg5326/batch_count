package com.batch.count.kafka.offset;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.HashMap;
import java.util.Map;

/**
 * 오프셋 추적기 (Offset Tracker)
 *
 * 이 클래스는 카프카 파티션별로 가장 높은 오프셋(위치 번호)을 추적합니다.
 * ClickHouse에 데이터를 성공적으로 저장한 후,
 * 여기에 기록된 오프셋까지 "처리 완료" 표시(commit)를 합니다.
 *
 * 초등학생 예시:
 * 책을 읽을 때 마지막으로 읽은 페이지에 책갈피를 꽂는 것과 같습니다.
 * - 1장을 읽으면 → 책갈피를 1페이지에 꽂습니다
 * - 3장까지 읽으면 → 책갈피를 3페이지로 옮깁니다
 * - 나중에 다시 읽을 때 책갈피가 있는 곳부터 읽으면 됩니다
 *
 * 왜 필요한가?
 * - 카프카에서 메시지를 읽으면 "여기까지 읽었어요"라고 알려줘야 합니다
 * - 그래야 서버가 다시 시작되어도 읽은 곳부터 이어서 읽을 수 있습니다
 * - 이 클래스가 "마지막으로 읽은 위치"를 기억하는 역할을 합니다
 *
 * 오프셋(Offset)이란?
 * - 카프카 파티션 안에서 메시지의 순서 번호입니다
 * - 예: 0번 메시지, 1번 메시지, 2번 메시지, ...
 * - 오프셋이 클수록 최신 메시지입니다
 *
 * 파티션(Partition)이란?
 * - 카프카 토픽을 여러 조각으로 나눈 것입니다
 * - 예: 토픽 "event_log"가 3개의 파티션으로 나뉘어 있으면
 *   파티션0, 파티션1, 파티션2 각각에 메시지가 저장됩니다
 *
 * 주의: 이 클래스는 CDI 빈이 아닙니다 (일반 자바 객체).
 * ClickHouseBatchService에서 직접 생성하여 사용합니다.
 */
public class OffsetTracker {

    /**
     * 파티션별 최대 오프셋을 저장하는 맵
     *
     * Key: TopicPartition (토픽 이름 + 파티션 번호)
     * Value: Long (해당 파티션에서 읽은 가장 큰 오프셋)
     *
     * 예:
     * {
     *   (event_log, 0) → 150,   ← 파티션0에서 150번까지 읽음
     *   (event_log, 1) → 230,   ← 파티션1에서 230번까지 읽음
     *   (event_log, 2) → 87     ← 파티션2에서 87번까지 읽음
     * }
     */
    private final Map<TopicPartition, Long> offsets = new HashMap<>();

    /**
     * 레코드의 오프셋을 추적합니다
     *
     * 하나의 ConsumerRecord에서 파티션과 오프셋 정보를 가져와서
     * 해당 파티션의 최대 오프셋을 업데이트합니다.
     *
     * 초등학생 예시:
     * "3장 5페이지를 읽었어요" → 3장의 책갈피를 5페이지로 옮깁니다
     * (단, 이미 8페이지에 책갈피가 있다면 옮기지 않습니다 - 더 큰 값만 유지)
     *
     * @param record 카프카에서 읽은 레코드
     */
    public void track(ConsumerRecord<?, ?> record) {
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        // merge: 기존 값이 없으면 새 값을 넣고, 있으면 둘 중 큰 값을 유지합니다
        offsets.merge(tp, record.offset(), Math::max);
    }

    /**
     * commitSync에 전달할 오프셋 맵을 생성합니다
     *
     * 중요: 카프카에서 커밋할 때는 "다음에 읽을 위치"를 지정해야 합니다.
     * 따라서 실제 읽은 오프셋에 +1을 해서 전달합니다.
     *
     * 초등학생 예시:
     * 5페이지까지 읽었으면 책갈피를 6페이지에 꽂습니다.
     * 그래야 다음에 읽을 때 6페이지부터 읽기 시작합니다.
     *
     * @return commitSync에 전달할 맵 (파티션 → 다음에 읽을 오프셋)
     */
    public Map<TopicPartition, OffsetAndMetadata> buildCommitMap() {
        Map<TopicPartition, OffsetAndMetadata> commitMap = new HashMap<>();

        offsets.forEach((tp, offset) ->
            // offset + 1: 다음에 읽을 위치를 지정합니다
            commitMap.put(tp, new OffsetAndMetadata(offset + 1))
        );

        return commitMap;
    }

    /**
     * 추적 데이터를 모두 비웁니다
     *
     * flush가 완료된 후 호출하여 다음 배치를 위해 초기화합니다.
     */
    public void clear() {
        offsets.clear();
    }

    /**
     * 추적 중인 오프셋이 있는지 확인합니다
     *
     * @return true면 추적 중인 데이터 없음, false면 있음
     */
    public boolean isEmpty() {
        return offsets.isEmpty();
    }

    /**
     * 추적 중인 파티션의 개수를 반환합니다
     *
     * @return 추적 중인 파티션 수
     */
    public int size() {
        return offsets.size();
    }
}
