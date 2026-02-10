package com.batch.count.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * 이벤트 로그 메시지 (Event Log Message)
 *
 * 이 클래스는 카프카에서 받은 이벤트 메시지를 나타냅니다.
 * 마치 "A라는 사람이 B1, B2, B3를 클릭했어요"라는 정보를 담는 상자입니다.
 *
 * 예를 들어:
 * - a_id: "사용자123" (어떤 사용자가 행동했는지)
 * - b_ids: ["광고1", "광고2", "광고3"] (사용자가 클릭한 광고들)
 *
 * JSON 예시:
 * {
 *   "a_id": "user_001",
 *   "b_id": ["banner_1", "banner_2", "banner_3"]
 * }
 *
 * record는 자바에서 데이터를 담는 특별한 클래스입니다.
 * 자동으로 getter, equals, hashCode, toString 메서드를 만들어줍니다.
 */
public record EventLogMessage(
    /**
     * a_id (A 식별자)
     *
     * 이벤트의 주체를 나타내는 고유 식별자입니다.
     * 예: 사용자 ID, 세션 ID 등
     *
     * @JsonProperty("a_id")는 JSON의 "a_id" 필드를
     * 자바의 aId 변수로 매핑해줍니다.
     */
    @JsonProperty("a_id") String aId,

    /**
     * b_ids (B 식별자 리스트)
     *
     * 이벤트와 관련된 대상들의 고유 식별자 리스트입니다.
     * 예: 클릭한 광고 ID 리스트, 본 상품 ID 리스트 등
     *
     * 하나의 a_id에 여러 개의 b_id가 연결될 수 있습니다.
     */
    @JsonProperty("b_id") List<String> bIds
) {
    /**
     * 유효성 검증 메서드
     *
     * 이 메시지가 올바른 형식인지 확인합니다.
     * 초등학생 예시: "숙제를 제출할 때 이름과 내용이 모두 있는지 확인하는 것"
     *
     * 검증 규칙:
     * 1. a_id가 null이 아니어야 함
     * 2. a_id가 빈 문자열이 아니어야 함 (공백만 있는 것도 안 됨)
     * 3. b_ids가 null이 아니어야 함
     * 4. b_ids가 빈 리스트가 아니어야 함 (최소 1개 이상)
     *
     * @return true면 올바른 메시지, false면 잘못된 메시지
     */
    public boolean isValid() {
        return aId != null && !aId.isBlank() &&
               bIds != null && !bIds.isEmpty();
    }
}
