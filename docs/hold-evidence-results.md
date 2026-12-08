# HOLD 증거 재조회 결과 (GPU-365)

Backend 요청 토픽: recovery.evidence.request, 결과 토픽: recovery.evidence.result.
분류기 type recovery.evidence_recheck_result/action recheck_fault만 수신한다.
배치·init 수신기는 이번 범위가 아니다.

## 활성화

기존 HOLD_RECOVERY_TABLE, HOLD_OPERATOR_TOKEN, HOLD_OPERATOR_ACTOR, KAFKA_BOOTSTRAP와
DynamoDB inbox GetItem/UpdateItem 권한 및 운영자 인증 프록시를 먼저 준비한다.
HOLD_EVIDENCE_REQUEST_TOPIC=recovery.evidence.request를 설정하면 결과 소비자도 켜진다.
HOLD_EVIDENCE_RESULT_TOPIC 기본값은 recovery.evidence.result.
HOLD_EVIDENCE_RESULT_GROUP 기본값은 backend-hold-evidence-<복구 inbox 테이블>.
같은 환경의 3개 Pod는 같은 group을 쓴다. 다른 환경/복구 테이블과 group을 공유하지 않는다.
요청/결과/lifecycle 토픽은 서로 달라야 한다. 요청 설정 없이는 기본 비활성이다.
토픽 생성만으로 API 인가·IAM·배포 설정이 완료되지 않는다. 이 PR은 운영 매니페스트나 Secret을 만들지 않는다.

## 처리

Kafka key=job_id, 봉투 type/source/schema_version/event_id와 요청 UUID·원본 사건 ID,
job·generation·cluster·action·요청 생존 시간·현재 HOLD 버전·취소 여부를 검증한다.
result event_id의 / 구분자는 정상이다. 원본 사건 ID와 UUID만 각자의 형식을 검사한다.
결과는 hold_evidence_request.result에 조건부 기록하고 중복·충돌은 첫 결과를 유지한다.
새 요청·변경된 HOLD·만료 요청 결과는 반영하지 않는다.
DynamoDB 장애나 CAS 충돌이면 오프셋을 커밋하지 않고 consumer를 재연결해 재수신한다.
유효하지 않은 메시지는 로그를 남기고 넘겨 뒤의 정상 결과를 막지 않는다.
웹 요청과 독립된 goroutine이므로 Kafka/DB 재시도가 API를 차단하지 않는다.

- published: 새 gpu.fault 발행 확인. newEventId 제공. 복구 성공·HOLD 해제 아님.
- no_evidence / lookup_failed: 결과를 표시하고 같은 HOLD가 유지될 때 새 UUID 재요청 허용.
- execution_inactive: 끝난 실행으로 안내, 재조회 잠금 유지.
- 결과 없는 요청: accepted/published 후 15분 만료. HTTP 발행 재시도는 같은 UUID 사용.
- 같은 UUID로 재전송한 완료 요청은 저장된 결과만 반환한다.

결과 처리에서는 복구 state·generation·owner나 hold_recheck_request를 바꾸지 않는다.
새 gpu.fault는 기존 복구 컨트롤러의 신원·정책·종료 증거 검증을 별도로 통과해야 한다.
Kafka 결과 토픽과 gpu.fault 간 도착 순서를 가정하지 않는다.

## 적용 확인

운영자 인증을 거쳐 현재 HOLD의 recheck_fault 요청을 보낸다.
소비자 로그에 저장소/커밋 재시도가 없는지, latestRequest.state=completed와 resultCode,
published일 때 newEventId를 확인한다. no_evidence/lookup_failed에서 새 UUID 재요청,
원본 HOLD 변경 뒤 오래된 결과가 반영되지 않는지 확인한다.
이 문서는 코드 계약이며 운영 E2E 성공 기록을 대신하지 않는다.
