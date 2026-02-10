package com.batch.count.model;

/**
 * 집계된 카운트 (Aggregated Count)
 *
 * 이 클래스는 특정 a_id에 대한 "고유한 b_id의 개수"를 나타냅니다.
 *
 * 초등학생 예시:
 * 철수가 오늘 여러 번 과일을 샀습니다:
 * - 사과를 2번 샀어요
 * - 바나나를 3번 샀어요
 * - 사과를 또 1번 샀어요
 * - 포도를 1번 샀어요
 *
 * 질문: "철수가 몇 종류의 과일을 샀나요?"
 * 답: 3종류 (사과, 바나나, 포도) ← 이게 distinctBCount입니다!
 *
 * 실제 예시:
 * EventLogMessage들:
 *   1. a_id="user_001", b_ids=["ad_1", "ad_2"]
 *   2. a_id="user_001", b_ids=["ad_2", "ad_3"]
 *   3. a_id="user_001", b_ids=["ad_1"]
 *
 * 평탄화 후:
 *   - user_001 - ad_1 (2번 나옴)
 *   - user_001 - ad_2 (2번 나옴)
 *   - user_001 - ad_3 (1번 나옴)
 *
 * 집계 결과:
 *   AggregatedCount: a_id="user_001", distinctBCount=3
 *   (고유한 광고: ad_1, ad_2, ad_3 = 총 3개)
 *
 * 이 정보는 ClickHouse에서 집계한 후,
 * 종료 메시지를 받으면 MariaDB에 최종적으로 저장됩니다.
 *
 * record는 자바에서 데이터를 담는 특별한 클래스입니다.
 * 자동으로 getter, equals, hashCode, toString 메서드를 만들어줍니다.
 */
public record AggregatedCount(
    /**
     * a_id (A 식별자)
     *
     * 집계 대상의 고유 식별자입니다.
     * 예: 사용자 ID, 세션 ID 등
     */
    String aId,

    /**
     * 고유한 B의 개수 (Distinct B Count)
     *
     * 이 a_id와 연결된 고유한(중복 제거된) b_id의 개수입니다.
     *
     * "distinct"는 "중복을 제거한"이라는 뜻입니다.
     * 예: [1, 2, 2, 3, 1]의 distinct count는 3입니다 (1, 2, 3)
     *
     * long 타입은 매우 큰 정수를 저장할 수 있는 자바 자료형입니다.
     * (-9,223,372,036,854,775,808 ~ 9,223,372,036,854,775,807)
     */
    long distinctBCount
) {}
