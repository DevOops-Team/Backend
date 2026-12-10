# 관리자 VPN 상태 재확인 (GPU-220 · GPU-365)

기존 HOLD API와 운영자 세션을 확장하며 새 라우트·DynamoDB 접근·SQL migration·Kafka 서버 코드는 추가하지 않는다.

## 요청

GET /api/admin/holds/{sourceEventId}는 기존 data.v_recovery_hold_state를 조회한다.
복컨이 보낸 serviceInterruption.kind=vpn, 최신 HOLD와 availableActions의 recheck_vpn을 함께 확인한다.
서명키·요청 토픽 설정, 90초 이내 projection, 작업·원래 세대·상태 버전·HOLD 시각이 필요하다.

POST /api/admin/holds/{sourceEventId}/requests의 action에 recheck_vpn을 추가한다.
기존 필드(requestId/stateVersion/generation/reasonCode/holdRecordedAt)에 조회 사유 note를 함께 보낸다.
actor는 서버의 운영자 세션에서 결정한다. 기존 HMAC 정규화·15분 만료·job_id 키로
recovery.evidence.request에 recovery.evidence_recheck_requested를 발행한다.
응답 published는 Kafka 전달 확인이며 복구 완료가 아니다.

분류기와 복컨이 같은 recovery.evidence_recheck_requested 원본을 각각 구독한다.
분류기는 action=recheck_vpn으로 실제 VPN·AWS·수집 경로를 조회하며, 복컨은 서명·원본 VPN HOLD·현재 권한을 검증한다.
별도 중계 type이나 두 번째 요청 메시지는 없다. K8s #181의 최신 계약을 따른다.

## 기존 projection 재사용

Data 023 요청 뷰는 recheck_fault/recheck_after_repair만 허용한다.
VPN 결과를 이 뷰에서 추정하지 않고 복컨 recovery.state의 vpnRecheck를 그대로 읽는다.
Data 021의 상태 snapshot JSONB는 payload 전체를 보존하므로 새 migration이나 직접 events 조회가 필요 없다.

추가 응답:
- serviceInterruption: {kind: vpn, blocked: boolean}
- vpnRecheck: {requestId, pending, expiresAt(Unix seconds), resultCode}
- latestRequest: action=recheck_vpn, handler=controller, state/outcome=accepted/consumed/expired/rejected.

pending은 accepted, 완료 결과는 consumed로 표시한다. consumed는 조회 처리 완료이며 HOLD 해제를 뜻하지 않는다.
published 결과는 실제 정상화 근거 발행, still_down/lookup_failed는 HOLD 유지다.
중단·취소·다른 실행으로 전환된 작업은 복컨이 재개를 거절한다.
동일한 UUID가 현재 snapshot에 있으면 기존 상태만 반환하고 추가 발행하지 않는다.
그 외 네트워크 재전송의 최종 중복 방지와 범위 검증은 복컨의 영속 receipt가 담당한다.
분류기 결과는 published(+new_event_id), still_down, lookup_failed, execution_inactive 네 가지다.
만료 요청에는 분류기 결과가 없어도 복컨이 15분 만료를 반영한다.
분류기 결과가 요청보다 먼저 도착해도 복컨이 영속 보관 후 연결하며, Backend는 다음 상태 snapshot을 읽는다.

## 연동 검증

Frontend ‘VPN 상태 재확인’ → 기존 POST → HMAC 검증 → 분류기 실조회 → 결과/정상화 → 복컨 snapshot → UI를 확인한다.
자동 정상화는 유지한다. 오래된 원본·분류기 재시작·아직 단절·조회 실패·만료·취소·원본 세대1/펜싱 세대2를 시험한다.
이 PR만으로 Monitoring 수신기 구현이나 EKS E2E 완료를 주장하지 않는다.
