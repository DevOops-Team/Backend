# 관리 JobSet 신원 기록 (GPU-322 · GPU-345)

Backend는 첫 제출과 사용자 다시 시작에서 관리 클러스터 Create 응답의 실제 UID를 펜싱 표에 기록한다.
복구 컨트롤러가 쓰는 `new_jobset_name` · `new_jobset_uid`는 갱신하거나 지우지 않는다.

## 실행 순서

1. S3 제출 원본에는 `jobset-identity` 선행 init과 임의의 생성 토큰을 포함한다. 사용자 재시작에는 새 토큰을 만든다.
2. 펜싱 항목 생성 또는 사용자 재시작 세대 증가를 먼저 처리한다.
3. 관리 JobSet을 생성하고 응답 객체의 name · UID · job/generation label을 확인한다.
4. 현재 세대이며 recovery_phase가 없거나 COMPLETED일 때만 `jobset_name`, `jobset_uid`, `jobset_identity_token`을 한 UpdateItem으로 기록한다. 다른 UID·토큰으로 덮어쓰지 않는다.
5. Pod의 첫 init은 DynamoDB를 ConsistentRead로 읽어 같은 세대·이름·UID 존재·생성 토큰을 확인한다. 성공해야 다음 `ckpt-init`, sidecar, trainer가 실행된다.

Kueue의 admission과 Backend UpdateItem은 서로 원자적이지 않다. JobSet을 suspend로 만들더라도 Kueue가 해제할 수 있어 그것만으로 순서를 보장하지 않는다.
선행 init은 Kueue가 먼저 Pod를 만들어도 ckpt-init 실행을 막는다. 토큰은 같은 이름으로 재생성된 JobSet이 이전 UID 기록을 사용하지 못하도록 한다.
복구 제출에는 기존 계약의 matching `new_jobset_name` · `new_jobset_uid`를 사용한다. 기존 recovery renderer는 모든 init의 GENERATION을 갱신한다.

## 실패와 재시도

UID 누락·신원 불일치·UpdateItem 실패이면 API는 `IDENTITY_RECORD_FAILED` 오류를 돌려주며 제출/재시작 성공 사건을 기록하지 않는다.
JobSet은 삭제하지 않는다. UID와 토큰을 보존해 사용자 재시작 요청을 재시도할 수 있게 한다. AlreadyExists일 때 API에서 실제 기존 객체를 조회해 그 UID·토큰을 사용하며 새 요청의 임의 토큰을 덮어쓰지 않는다.

일치하는 기록이 없으면 선행 init은 120초 대기 예산 후 실패한다. 진행 중인 AWS 요청의 타임아웃·재시도 시간은 추가될 수 있다. generation이 앞서갔거나 AWS 접근 오류가 나면 통과시키지 않는다.
이 단계의 실패는 `ckpt-init` 실행 전 실패이므로 `job.init_failed`가 아닌 Pod/JobSet 실패로 보인다.
DynamoDB 응답 타임아웃은 실제 저장 성공 여부가 불명확할 수 있다. 실제로 저장된 일치 기록을 선행 init이 읽었다면 실행할 수 있다. 보장하는 것은 API 성공 여부가 아니라 **유효한 신원 기록 없이 ckpt-init을 실행하지 않는 것**이다.

첫 제출 실패 건은 작업 목록에서 확인하고 중단 후 다시 시작하거나 새 작업으로 제출한다. 사용자 재시작은 같은 JobSet이 아직 있고 UI/DB가 이전 CANCELLED 세대를 보여주는 동안 같은 요청을 재시도할 수 있다.
세대 이동이나 다른 UID 바인딩은 자동으로 덮어쓰지 않는다.

사용자 재시작으로 세대를 올릴 때 이전 일반 신원 필드 세 개를 지운다. 승인 checkpoint·retry_count·복구의 new_jobset_*는 유지한다.

## IAM과 다른 컴포넌트

배포된 `devoops-prod-onprem-backend`의 `backend-data-access` 정책은 펜싱 표에 PutItem/UpdateItem을 허용하며 속성·LeadingKeys 조건이나 권한 경계가 없다.
선행 init은 기존 training/trainer Pod 역할의 GetItem만 사용한다. Kubernetes JobSet Get 권한도 기존 Backend Role에 있다. IaC/Gitops 권한 변경은 필요 없다.

이 변경은 UID 공급과 ckpt-init 전 실행 순서를 맡는다. Data GPU-322는 첫 실행 실패 payload를 만들 때 matching `jobset_name`/`jobset_uid`를 읽어야 하고,
복구 컨트롤러 GPU-345는 그 관리 UID를 현재 배치와 대조해야 한다. 이 Backend PR만으로 두 컴포넌트의 소비 코드를 대신하지 않는다.

Go race 테스트·동적 Kubernetes fake·gate Python 테스트로 순서, 기록 실패, 재시도, 세대 이동을 검증한다. EKS 미준비로 실제 Pod/권한 회수 시험은 수행하지 않았다.
