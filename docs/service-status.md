# VPN 서비스 상태 API (GPU-412)

`GET /api/service-status`는 일반 화면의 안내/클릭 차단을 위한 공개 읽기 API다.
복컨이나 DynamoDB를 직접 호출하지 않고 `data.v_recovery_hold_state`만 읽는다.
작업 ID·계정·진단·자격증명은 반환하지 않는다. 기존 API 인증 정책을 바꾸지 않는다.

복컨 `recovery.state` payload에 아래 필드를 추가한다. 기존 collector는 payload 전체를
JSONB snapshot에 보존하므로 새 테이블·DB 마이그레이션은 필요하지 않다.

```json
{"serviceInterruption":{"kind":"vpn","blocked":true}}
```

명시적인 `site/network/hold`, `site_evidence.state=down/cause=management_path` 원본만
대상이다. 임의 `collector_unhealthy`, S3 오류, 정보 부족 HOLD를 VPN으로 추측하지 않는다.
HOLD·진행 중 복구는 true, 정상화 이력 종료 또는 최종 복구 완료는 false다.
여러 VPN 사건 중 하나라도 활성 상태면 전체 일반 화면 차단 상태를 반환한다.

오래된 활성 사건은 90초 뒤에도 blocked=true를 유지하고 projectionFresh=false로 표시한다.
DB/뷰/형식 오류는 503이며 정상 응답으로 대체하지 않는다. 명시적 차단 해제 snapshot을
받아야 열린다. 이 필드가 아직 없는 기존 snapshot은 대상에서 제외되므로 반드시
복컨 스냅샷 필드 반영을 확인하고 Frontend를 배포한다.

## 반영 순서

1. 복컨의 hold_control 스냅샷 발행이 켜져 있고 collector가 recovery.state를 상태 표에 적재하는지 확인.
2. 복컨 릴리스 후 VPN 원본 snapshot에 serviceInterruption 및 새 stateVersion이 포함되는지 확인.
3. Backend 배포 후 API의 no-store, 활성/정상화 상태와 DB 읽기 실패 시 503 확인.
4. Frontend 배포. 메인(/)·관리자(/admin)·관리자 로그인(/login)은 진입 가능해야 한다.
5. 일반 페이지 직행, 모바일, Tab/Escape/배경 클릭, API 실패/지연, 복구 후 자동 해제를 확인.

Frontend는 5초마다 상태를 확인한다. 복컨 상태 발행 기본 30초와 수집 지연이 더해지므로
실시간 푸시나 즉시 차단을 보장하는 기능은 아니다. UI 오버레이는 API 접근 권한이나
진행 중 학습/업로드 중단 명령을 대체하지 않는다.
