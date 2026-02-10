package com.batch.count.model;

import java.time.Instant;

/**
 * 평탄화된 이벤트 (Flattened Event)
 *
 * 이 클래스는 하나의 이벤트를 "펼쳐놓은" 형태를 나타냅니다.
 *
 * 초등학생 예시:
 * 원래 메시지: "철수가 사과, 바나나, 포도를 샀어요"
 * 평탄화:
 *   1. "철수가 사과를 샀어요 (오후 2시)"
 *   2. "철수가 바나나를 샀어요 (오후 2시)"
 *   3. "철수가 포도를 샀어요 (오후 2시)"
 *
 * 원래 형태:
 * EventLogMessage: a_id="철수", b_ids=["사과", "바나나", "포도"]
 *
 * 평탄화 후:
 * FlattenedEvent: a_id="철수", b_id="사과", eventTime="2024-01-01 14:00:00"
 * FlattenedEvent: a_id="철수", b_id="바나나", eventTime="2024-01-01 14:00:00"
 * FlattenedEvent: a_id="철수", b_id="포도", eventTime="2024-01-01 14:00:00"
 *
 * 왜 평탄화가 필요한가요?
 * - 데이터베이스에 저장하기 쉽습니다
 * - 나중에 "철수가 사과를 샀나요?"같은 질문에 쉽게 대답할 수 있습니다
 * - 각 b_id별로 집계하기 편합니다
 *
 * record는 자바에서 데이터를 담는 특별한 클래스입니다.
 * 자동으로 getter, equals, hashCode, toString 메서드를 만들어줍니다.
 */
public record FlattenedEvent(
    /**
     * a_id (A 식별자)
     *
     * 이벤트의 주체를 나타내는 고유 식별자입니다.
     * 예: 사용자 ID, 세션 ID 등
     */
    String aId,

    /**
     * b_id (B 식별자)
     *
     * 이벤트와 관련된 하나의 대상 식별자입니다.
     * 원래 EventLogMessage에서는 여러 개의 b_id가 리스트로 있었지만,
     * 평탄화 과정에서 각각 하나씩 분리되었습니다.
     *
     * 예: 클릭한 광고 ID, 본 상품 ID 등
     */
    String bId,

    /**
     * 이벤트 시간 (Event Time)
     *
     * 이 이벤트가 발생한 시간을 나타냅니다.
     * Instant는 자바에서 시간을 나타내는 클래스로,
     * "2024-01-01T14:30:00Z" 같은 형식으로 저장됩니다.
     *
     * 예: 사용자가 광고를 클릭한 시각, 상품을 본 시각 등
     */
    Instant eventTime
) {}
