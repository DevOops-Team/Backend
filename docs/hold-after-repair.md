# HOLD 수정 후 운영자 재검토

두 요청은 새 작업이나 새 장애 사건을 만들지 않고 기존 event#sourceEventId의 hold_recheck_request에 기록합니다. Kafka evidence 재조회 토픽과 별개의 경로입니다.

- S3/init 비일시 오류: 실제 학습 역할로 실패한 객체 접근 또는 설정 검증에 성공한 뒤 요청합니다.
- straggler_capacity_insufficient / straggler_capacity_unknown: 문제 노드를 제외한 용량을 확보하고 현재도 같은 실행이 느려 이전이 필요한지 확인한 뒤 요청합니다.
- API: POST /api/admin/holds/{sourceEventId}/requests, action=recheck_after_repair.
- 기존 운영자 인증이 필요합니다. requestId, generation, reasonCode, holdRecordedAt, note를 보냅니다.
- Frontend는 확인 체크와 검증 내용을 요구하며, 확인 문구와 검증 내용을 note에 남깁니다. 이는 운영자 진술이며 AWS 접근 성공이나 현재 지연을 기계적으로 입증한 증거는 아닙니다.
- Backend는 현재 HOLD·동일 세대·사유·기록 시각·미취소 여부를 확인하고 조건부 갱신으로 저장합니다. capacity HOLD에 이미 RR이 있으면 이 요청을 제공하지 않습니다.
- 같은 UUID 재전송은 같은 요청을 반환합니다. 소비 전 중복 새 요청은 거부합니다.
- hold_poll_next_at=0으로 기존 컨트롤러 재확인을 깨웁니다. 요청은 15분 유효하며 강제 HOLD 해제가 아닙니다.
- 컨트롤러는 현재 실행 권한, 배치 신원, 용량과 정책, 자동 이전·복구 한도 등을 재검사합니다. 스트래글러 재사건 없이 운영자 요청으로 재평가할 수 있지만 요청 접수는 이전 시작·복구 완료를 뜻하지 않습니다.
- 요청이 소비돼도 옛 실행 종료 증거·ACK·새 배치·복원 후 step 증거가 필요합니다. 기존 복구 ID를 유지합니다.
- VPN/site/API 연결 안내는 이 변경으로 수동 요청을 추가하지 않습니다. 기존 외부 조치 안내를 유지합니다.
- S3 수정 버튼은 IAM·버킷 정책·KMS를 변경하거나 AWS에 직접 검증 요청을 하지 않습니다. 운영자가 먼저 수정·검증해야 합니다.
