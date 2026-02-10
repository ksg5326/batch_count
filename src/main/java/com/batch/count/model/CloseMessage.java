package com.batch.count.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * 종료 메시지 (Close Message)
 *
 * 이 클래스는 카프카에서 받은 "종료" 메시지를 나타냅니다.
 * 마치 "이제 A에 대한 작업이 끝났어요, 최종 결과를 저장해주세요"라는
 * 신호를 담는 상자입니다.
 *
 * 예를 들어:
 * - "사용자123의 활동이 끝났습니다" → 지금까지 모은 데이터를 MariaDB에 저장
 *
 * JSON 예시:
 * {
 *   "a_id": "user_001"
 * }
 *
 * 이 메시지를 받으면:
 * 1. ClickHouse에서 해당 a_id의 집계 결과를 조회합니다
 * 2. 조회한 결과를 MariaDB에 최종적으로 저장합니다
 *
 * record는 자바에서 데이터를 담는 특별한 클래스입니다.
 * 자동으로 getter, equals, hashCode, toString 메서드를 만들어줍니다.
 */
public record CloseMessage(
    /**
     * a_id (A 식별자)
     *
     * 종료할 이벤트의 주체를 나타내는 고유 식별자입니다.
     * 예: 사용자 ID, 세션 ID 등
     *
     * 이 a_id에 대한 모든 작업이 끝났으므로,
     * 최종 집계 결과를 MariaDB에 저장해야 합니다.
     *
     * @JsonProperty("a_id")는 JSON의 "a_id" 필드를
     * 자바의 aId 변수로 매핑해줍니다.
     */
    @JsonProperty("a_id") String aId
) {
    /**
     * 유효성 검증 메서드
     *
     * 이 종료 메시지가 올바른 형식인지 확인합니다.
     * 초등학생 예시: "편지를 보낼 때 받는 사람 이름이 있는지 확인하는 것"
     *
     * 검증 규칙:
     * 1. a_id가 null이 아니어야 함
     * 2. a_id가 빈 문자열이 아니어야 함 (공백만 있는 것도 안 됨)
     *
     * @return true면 올바른 메시지, false면 잘못된 메시지
     */
    public boolean isValid() {
        return aId != null && !aId.isBlank();
    }
}
