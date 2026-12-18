# Backend

사용자가 화면에서 고른 **Hugging Face 모델 폴더 · jsonl 학습 데이터 · 학습 코드(train.py) · 설정**을 받아 학습 작업을 제출하고, 진행 상태를 돌려주는 Go(Gin) 서버입니다.
API는 Confluence `서비스 API 명세`(이 레포 `api/openapi.yaml`), JobSet은 `JobSet 템플릿 (합의안)`(ADR-12)을 따릅니다. 설계: `docs/superpowers/specs/2026-11-11-file-upload-submit-design.md`.

```
Frontend ──multipart(spec + model/* + data/* + train/*.py)──▶ Backend (온프레 platform)
   ① S3 datasets/<id>/v1/{model,data,code}/ 스트리밍 + manifest.json
   ② 체크포인트 간격 계산 (Young/Daly τ = √(2·C·M)) → code/<id>/train.py(사본) · config.json · jobset.json
   ③ DynamoDB 펜싱 첫 항목 (generation 1)
   ④ 관리 클러스터에 JobSet 제출 → Kueue → dispatcher → MultiKueue → EKS
   ⑤ Kafka job.lifecycle ← job.submitted
EKS 학습 Pod: ckpt-init(데이터 · 모델 · train.py 받기) → trainer(torchrun /data/code/train.py) + ckpt-sidecar(체크포인트 승인 · 진행률 → Kafka)
Kafka job.lifecycle ──▶ collector(Data) ──▶ PostgreSQL gpuf_data (job_runs · job_progress · checkpoints)
Frontend ◀── 폴링 ── Backend ◀── 데이터 DB v_job_status (backend_ro, 상태 · 진행률 · 체크포인트) + 관리 클러스터 JobSet(이름 · 설정)
```

## API

| 메서드 · 경로 | 내용 |
|---|---|
| `GET /api/training/options` | 방식 · GPU 범위 · 하이퍼파라미터 기본값과 범위 · 업로드 상한 · 체크포인트 계산 기본값 · `namedDatasets`(학습 이름 → S3 고정 데이터셋, 설정 `named_datasets`. 화면에서 그 이름을 적으면 파일 없이 `spec.dataset`으로 제출, GPU-160. 기본 `devoops` → `qwen25-14b-wikitext103` v1) |
| `POST /api/uploads` | 직접 업로드 준비 (GPU-278). JSON 파일 목록(`path` = multipart 파트 이름 규칙, `size`, `sha256` hex) → `datasets/<id>/v1/manifest.json`을 쓰고 파일마다 presigned PUT URL(크기 · sha256 서명, `headers`를 PUT에 그대로)을 돌려준다. 브라우저가 S3에 직접 올리므로 Cloudflare 요청 100MB 제한을 피한다. 큰 파일은 multipart(`partBytes` + 조각별 `parts` sha256 → 조각마다 URL, 제출 때 Backend가 조각 확인 후 완료, 상태는 `datasets/<id>/v1/upload.json`). URL은 1시간(또는 Roles Anywhere 세션 만료) 안에 PUT 시작 |
| `POST /api/jobs` | multipart. 첫 파트 `spec`(JSON), 이어서 `model/<폴더>/<경로>` 파일들(`config.json` 필수), `data/<파일>.jsonl` 1개 이상, `train/<파일>.py` 정확히 1개(최대 1MiB, `/data/code/train.py`로 주입). 경로는 파트 **이름**에 넣는다. 직접 업로드 뒤에는 spec `upload: {id}`만(파일 파트 없음) — HeadObject로 크기 · sha256 확인, 작업 id = 업로드 id |
| `GET /api/jobs` · `/api/jobs/{id}` | 관리 클러스터 JobSet + 데이터 DB `v_job_status`의 상태 · 진행률 · 마지막 승인 체크포인트 |
| `GET /api/jobs/{id}/events` | 타임라인: 데이터 DB `job_runs` · `checkpoints`(세대별 제출 · 시작 · 종료, 승인 체크포인트) + 관리 클러스터 Event (메모리) |
| `GET /api/jobs/{id}/files` · `/files/{kind}/{name}` | `code/<id>/`의 train.py · config.json · jobset.json, 업로드 manifest.json 앞부분 |
| `GET /api/jobs/{id}/model` · `/model/files/{name}` | 학습 완료(SUCCEEDED) 모델 = 데이터 DB `checkpoints`의 마지막 승인본(ADR-30)과 그 manifest.json의 파일 목록. 파일은 누를 때 만든 15분짜리 S3 presigned URL(`jobs/<id>/gen-N/step-N/<파일>`)로 302, 브라우저가 S3에서 직접 받는다. manifest에 있는 이름만 |

오류는 `{"error","code","fields"}`: 400 입력 · 409 중복(모델은 `NOT_FINISHED` = 학습 안 끝남) · 413 업로드 상한 초과 · 502 S3 · 관리 클러스터 · DynamoDB(펜싱).

## 체크포인트 간격

- Backend: `C = 저장 파라미터 수 × bytes_per_param(12) ÷ 쓰는 Pod 수 ÷ write_bytes_per_second`, `τ = max(min_interval_seconds, √(2·C·mtbf_seconds))` → config.json `checkpoint_policy` (GPU-261). 저장 파라미터 수는 full = 모델 전체, qlora = LoRA 어댑터 Σ r·(in+out)이고 모델 safetensors 헤더의 텐서 모양으로 센다(헤더만 읽음). 쓰는 Pod 수는 FSDP = GPU 수, DDP = 1
- 학습 방식 (GPU-262): spec `finetune` = `full`(기본) · `qlora`(FSDP만) → config.json schema 3 `finetune {method, lora}`. LoRA 값은 설정 `finetune_methods.qlora.lora`. trainer 이미지(하네스)가 schema 3을 받는 버전이어야 한다
- **지금은 100 step 고정 (GPU-298)**: 설정 `checkpoint.every_steps`(기본 100)가 0보다 크면 config.json schema 4 `checkpoint_policy.every_steps`로 보내고 trainer가 그 step마다 저장한다(측정·변환 안 함). 위 Young/Daly 값도 계속 계산해 같이 보낸다 → `every_steps: 0`으로 바꾸면 코드 수정 없이 원래 계산 간격으로 돌아간다. trainer 이미지(하네스)가 schema 4를 받는 버전이어야 한다
- train.py (`every_steps` 0일 때): 처음 `warmup_measure_steps` step의 시간으로 예상 학습 시간 T를 구해 저장 횟수 n = ⌊T/τ⌋, step 간격 ⌈전체 step/n⌉ (마지막 step은 항상 저장)
- 기본값은 `internal/settings/default.json` `checkpoint`(M = 6시간). 검증 때 짧게 보려면 `BACKEND_SETTINGS`로 M · 하한을 낮춘다

## 환경 변수

| 변수 | 기본값 | 설명 |
|---|---|---|
| `S3_BUCKET` | (필수) | 체크포인트 버킷 하나에 code · datasets · jobs (ADR-14) |
| `FENCING_TABLE` | `devoops-prod-fencing` | 세대 · owner · 승인본 (ADR-6) |
| `KAFKA_BOOTSTRAP` | 비어 있음 | `job.lifecycle` 브로커. Backend가 job.submitted를 보낸다(collector가 DB에 저장, payload `jobset_sha256` · `jobset_uri`는 복구 컨트롤러가 제출 원본 확인에 씀, GPU-271). 비우면 안 보냄. JobSet의 ckpt-sidecar에도 넘김 |
| `KAFKA_TOPIC_LIFECYCLE` | `job.lifecycle` | |
| `PGHOST` · `PGPORT` · `PGDATABASE` · `PGUSER` · `PGPASSWORD` · `PGSSLMODE` | 비어 있음 | 데이터 DB(`gpuf_data`, 계정 `backend_ro`, Data `db/004`). 화면 상태 · 진행률 · 타임라인을 읽는다. `PGHOST`를 비우면 관리 클러스터 상태만. DB 장애 때도 목록은 관리 클러스터 상태로 나온다 |
| `TRAINER_IMAGE` | (필수) | `ghcr.io/devoops-team/trainer@sha256:…` (Data 레포 `trainer/`, 봇이 Gitops에 digest) |
| `CHECKPOINT_IMAGE` | (필수) | `ghcr.io/devoops-team/checkpoint@sha256:…` (Data `checkpoint/`) |
| `TRAINING_NAMESPACE` | `training` | |
| `TIMELINE_POLL` | `5s` | 타임라인 tracker가 학습 namespace의 Event · Workload를 나열하는 주기 (replica마다) |
| `AWS_REGION` | `us-east-2` | AWS 자격은 SDK 기본 체인 |
| `KUBECONFIG` · `KUBE_CONTEXT` | 클러스터 안 | |
| `BACKEND_SETTINGS` | 내장 `default.json` | 큐 · 이미지 · Pod 자원 · 학습 옵션 · 체크포인트 · 업로드 상한 · 복구 판단 기준 화면 문구(`recovery_criteria`) |
| `UNLEASH_ADMIN_URL` · `UNLEASH_ADMIN_TOKEN` · `UNLEASH_UI_URL` | 비어 있음 | Admin 「복구 판단 기준」 페이지 (GPU-438). `http://unleash.platform.svc:4242`, Unleash Editor 사용자 `admin-page`의 개인 토큰(Secret `platform/unleash` `admin-api-token`), 화면 링크 `http://172.30.0.21:30881`. 앞의 둘 중 하나라도 비우면 페이지가 비활성 |
| `UNLEASH_URL` · `UNLEASH_API_TOKEN` | 비어 있음 | 복구 판단 기준 플래그 (ADR-55). `http://unleash.platform.svc:4242/api`와 Backend 토큰(Secret `platform/unleash` `backend-api-token`). 비우면 모든 기준을 `baseline`으로 보여 준다 |
| `ALLOWED_ORIGIN` · `LISTEN_ADDR` | `http://localhost:5173` · `:8080` | |

## 구조

```
cmd/api/                    배선 (config → repository → service → handler)
internal/handler/           Gin, multipart 스트리밍 → service.UploadSource
internal/service/           제출 · 조회 로직
internal/service/ckptpolicy Young/Daly 간격
internal/service/jobspec    합의안 JobSet 렌더링 (ckpt-init · ckpt-sidecar · trainer)
internal/service/jobview    데이터 DB 행(v_job_status · job_runs · checkpoints) → 잡별 상태 · 진행률 · 타임라인 (GPU-185)
internal/service/timeline   Kubernetes Event · Workload → 타임라인
internal/repository/        S3 · 관리 클러스터 · DynamoDB(펜싱) · Kafka(job.submitted 발행) · 데이터 DB(읽기) · 메모리 타임라인
internal/settings/          default.json
api/openapi.yaml            API 명세 (테스트가 Gin 라우트와 비교)
```

## 테스트 · CI

```sh
go test -race ./...                         # 순수 로직 (설정 · 간격 계산 · JobSet 렌더링 · 봉투 · 라우트 ↔ 명세)
```

외부 시스템(S3 · DynamoDB · 관리 클러스터 · Kafka)의 동작을 흉내 내는 테스트는 두지 않는다. 동작은 실제 인프라에 배포해 확인한다.
예외: `internal/service/job_test.go`는 관리 클러스터 상태와 데이터 DB 기록을 **합치는 규칙**(DB 장애 때 클러스터 상태 유지, 타임라인 중복 제거)만 메모리 값으로 확인한다.

데이터 DB 읽기 SQL은 Data 레포 `db/001_init.sql` · `db/003_job_progress.sql`을 적용한 PostgreSQL 16에서 확인한다 (CI는 건너뜀).

```sh
docker run -d --name pg -e POSTGRES_PASSWORD=test -e POSTGRES_DB=gpuf_data -p 55432:5432 postgres:16-alpine
docker exec pg psql -U postgres -d gpuf_data -c 'CREATE SCHEMA data'
for f in 001_init.sql 003_job_progress.sql; do docker exec -i pg psql -U postgres -d gpuf_data < ../Data/db/$f; done
BACKEND_TEST_PG=1 PGHOST=127.0.0.1 PGPORT=55432 PGUSER=postgres PGPASSWORD=test PGDATABASE=gpuf_data PGSSLMODE=disable \
  go test -run TestJobRecords ./internal/repository/
```

CI(`.github/workflows/ci.yml`): PR · develop push는 lint · 테스트 · 이미지 빌드(push 안 함). develop → main PR 머지 때만 버전을 붙여 배포한다 (ADR-40, GPU-136).

1. PR 본문(GitHub PR 설명 칸)의 `## 릴리스 노트`로 다음 버전을 계산한다. 형식은 `.github/pull_request_template.md`, 검사는 main 필수 검사 `release-notes / release notes`.
2. `ghcr.io/devoops-team/backend:{X.Y.Z, X.Y, main, sha-<7자리>}`를 push한다. description 라벨은 릴리스 노트 요약(Jira 키 포함)이다.
3. 버전 봇이 태그 `vX.Y.Z`와 GitHub Release를 만든다.
4. 배포 봇이 Gitops `onprem/platform/backend/overlays/onprem`에 `newTag: X.Y.Z` + digest를 반영한다.

릴리스 노트가 없는 main 머지는 이미지를 push하지 않는다. 버전 규칙과 봇 권한은 Gitops `tools/release/README.md`.

### 복구 횟수 초기화용 제출 간격 (GPU-308)

`job.lifecycle`의 `job.submitted.payload.checkpoint_every_steps`에는 해당 제출본 config.json의 `checkpoint_policy.every_steps`를 양의 정수일 때만 보냅니다. 동적 간격(`every_steps=0`)이나 유효한 고정 간격이 없으면 필드를 생략합니다. 복구 컨트롤러가 현재 세대의 승인본 진행을 판정하는 입력이며, Backend가 직접 retry_count를 초기화하지 않습니다. 배포 후 새 제출 이벤트부터 적용되고 기존 Kafka 사건은 소급 변경하지 않습니다.

## EKS GPU 현황 (GPU-355)

`GET /api/admin/gpus?cluster=eks-a`는 기존 Mimir의 외부 EKS kube-state-metrics와 DCGM을 **HTTP GET만**으로 조회한다. 온프레미스 관리 클러스터의 Node/Pod를 GPU 현황에 사용하지 않으며 워커 kubeconfig·AWS 변경 권한도 사용하지 않는다. 기존 작업 제출용 Kubernetes 연결은 그대로다.

`GPU_METRICS_URL=http://172.30.0.35:9009/prometheus`, `GPU_CLUSTERS=eks-a,eks-b,eks-c`로 설정한다. 요청 cluster는 허용 목록의 EKS만 선택할 수 있고 생략하면 첫 항목이다. 응답의 clusters는 선택 가능한 이름 목록이다. 클러스터별 데이터·동일 이름 노드를 섞지 않는다. GPU 자원이 있는 노드만 표시한다.

- `capacity` / `allocatable`: kube-state-metrics의 NVIDIA GPU 등록/할당 가능 리소스 단위. MIG/time-slicing에서는 물리 카드 수와 다를 수 있다.
- `requested`: 배치된 비종료 Pod의 **컨테이너 GPU 요청 합계**. namespace/Pod/UID/container로 중복 제거하며 Pod 정보·phase·Job ID·generation도 동일 UID로 연결한다. 완료 Pod와 아직 Node가 없는 Pod는 제외한다.
- `unallocated`: max(allocatable - requested, 0)의 참고 값. 스케줄러 effective 예약이나 Ready/cordon/taint/affinity/큐 정책까지 평가한 배치 가능량이 아니다. KSM만으로 GPU init/sidecar 순서를 확정할 수 없으므로 GPU init 요청·오래된 요청 지표가 있으면 requestsKnown=false로 요청/미할당 표시를 숨긴다.
- `inventoryStatus`: ok/partial/no_data/stale/unavailable/error/unconfigured. 수집 없음이나 수집기 실패를 GPU 0개로 표시하지 않는다. no_data만으로 EKS 미구축이라고 단정하지 않는다.
- `metricsStatus`: 센서 수집 상태. GPU UTIL/FB_USED/FB_FREE/GPU_TEMP의 120초 이내 유효 값만 반환하고 누락·오래된 값·DCGM 오류 sentinel은 null이다.

Admin의 GPU 요청 Pod·작업 버튼은 **Admin 내부의 해당 Job 전체 세대 흐름**을 연다. Job ID가 없는 Pod는 임의 연결하지 않는다. 클러스터 전환 시 이전 선택을 지운다. 일반 Training의 사용자 오류 타임라인으로 이동시키지 않는다.

Gitops는 이전 GPU 현황 전용 관리 클러스터 nodes/pods ClusterRole/Binding을 제거하고 GPU_CLUSTERS를 설정한다. 이 변경은 Mimir 조회만 하므로 새 EKS RBAC/IAM/credential이 필요 없다. 기존 GPU_METRICS_URL을 사용하므로 Backend(기본 EKS 목록으로 전환) → Gitops(이전 온프레 조회 권한 제거·EKS 목록 설정) → Frontend 순서로 적용한다. 구 Backend가 쓰던 권한을 먼저 제거하지 않는다. EKS 생성·GPU 설정·장애 주입·Job 조작은 수행하지 않는다.

라이브 검증은 `GPU_TEST_METRICS_URL`(Mimir base), 선택 사항 `GPU_TEST_CLUSTER`, `GPU_TEST_OUTPUT`(로컬 JSON 출력)로 `go test ./internal/repository -run TestGPUInventoryWithLiveEKSMonitoring -v`를 실행한다. 읽기 전용이며 별도 클러스터를 만들지 않는다.

## 복구 판단 기준 (ADR-55 · GPU-437)

복구 컨트롤러의 장애 판단 기준은 Unleash 플래그 `recovery.<판단>`이 작업마다 그 판단의 기준 중 하나로 정한다. 시험 라벨 전략(`ffTest`)과 운영 비율 전략(stickiness `jobId`)이 함께 걸린다.
기준은 여러 개일 수 있다(GPU-439). 맞은 전략의 variant 이름이 기준 이름이고, 플래그가 꺼졌거나 어느 전략에도 안 맞으면 `baseline`이다. variant 없는 전략(이전 플래그)은 `candidate`로 읽는다.

- 제출: spec `ff_test`(소문자 · 숫자 · `-`, 63자)는 JobSet 라벨 `devoops/ff-test`와 job.submitted payload `ff_test`가 된다. 클러스터 안 호출(잡 투입기 `--ff-test`)만 쓸 수 있다. Traefik을 거친 요청(`X-Forwarded-For`)에 넣으면 400이다.
- `GET /api/jobs/{id}/recovery-criteria`: `flags`는 지금 장애가 나면 쓸 기준이다. Backend가 복구 컨트롤러와 같은 조건(`jobId` · `ffTest`)으로 Unleash를 평가한다. `lastRecovery`는 현재 또는 마지막 복구가 복구 기록(`event#ID.criteria`)에 고정한 기준이다. 둘이 다르면 `lastRecovery`가 실제로 일어난 일이다.
- Unleash client API에는 플래그 설명이 없다. 그래서 화면 문구는 설정 `recovery_criteria`에 플래그 키로 둔다: `title`과 `criteria: [{name, label, text}]`(화면 순서, `baseline` 필수, 2~10개). 기준을 추가할 때 복구 컨트롤러 설정(`straggler_criteria` 등)과 같은 이름으로 넣고, 플래그를 폐기할 때 함께 지운다.

### Admin 페이지 (GPU-438 · GPU-439)

`GET /api/admin/recovery-criteria`는 플래그마다 기준 목록과 두 대상을 보여 준다. `test`는 「장애 테스트」(시험 라벨 전략), `production`은 「실제 배포」(운영 비율 전략)다. 대상마다 `rollout`%가 고른 기준(`selected`)을 1/n씩 받고, 나머지는 `baseline`이다.
`POST /api/admin/recovery-criteria/apply`는 화면의 「적용」으로, 바뀐 플래그를 한 번에 바꾼다. 모든 변경을 먼저 검사하고, 하나라도 틀리면 아무것도 쓰지 않는다. 쓰기는 write 권한 운영자만 할 수 있다.

- 전략이 ADR-55 형식(「시험 라벨」 · 「운영 비율」 하나씩, 다른 전략 없음, variant는 설정에 있는 기준)일 때만 바꾼다. 아니면 `misconfigured`로 보여 주고, 정리는 Unleash 화면에서 한다.
- 전략을 끄지 않는다. Unleash 8은 끈 전략도 SDK에 켠 것처럼 내려 준다. 시험 이름을 다 빼면 어떤 작업에도 없는 이름 `-`를 남기고, 기준을 다 빼면 `baseline`만 남긴다.
- 토큰은 Unleash Editor 사용자 `admin-page`의 개인 토큰이다. 플래그는 바꿀 수 있지만 사용자 · 토큰은 못 바꾼다. Unleash 이벤트 로그에는 `admin-page`로 남고, Backend 로그에는 운영자 이름이 함께 남는다.
- Unleash DB를 새로 만들면 `admin-page` 사용자와 토큰을 다시 만들어 Secret에 넣는다. 개인 토큰은 `INIT_*_API_TOKENS`로 만들 수 없다.

## Admin HOLD 요청

`GET /api/admin/holds/{eventId}`는 복구 inbox의 현재 상태, HOLD 진단과 허용 조치를 읽습니다.
`POST /api/admin/holds/{eventId}/requests`는 원본 사건 ID, 현재 세대·사유 코드·`holdRecordedAt`을 대조합니다.
Admin 사건 목록의 `recoveryId`로 원본을 찾습니다. Kafka 결과 알림의 ID는 사용하지 않습니다.
운영자는 새 요청에 UUID를 생성하고 HTTP 재시도 시 같은 UUID를 사용합니다.

- `recheck_after_repair`는 수정·검증 메모를 받아 복구 컨트롤러의 15분 유효 1회 요청을 기록합니다.
- 배치·분류기·init 재확인은 전용 토픽에 `recovery.evidence_recheck_requested`를 기존 Kafka 봉투 형식으로 발행합니다. payload에는 `request_id`, `action`, `source_event_id`, `recovery_id`, `hold_recorded_at`, `expires_at` 및 있는 경우 노드·Pod·JobSet 식별자가 들어갑니다. 수신 측은 만료와 현재 신원을 확인하고 동일한 원본 ID와 요청 ID를 중복 처리하지 않아야 합니다.
- `published`는 브로커 수신 확인입니다. 발행 실패 시 같은 UUID로 재요청합니다. 수신 측의 증거 발행과 복구 판정은 별도 경로입니다.

기본값에서는 제어 API가 비활성화됩니다. 운영 인가 계층에서 TLS를 통해 전달하는 서버 전용 `HOLD_OPERATOR_TOKEN`과 그 신원 `HOLD_OPERATOR_ACTOR`를 설정합니다. 토큰은 브라우저 번들에 넣지 않습니다. `HOLD_RECOVERY_TABLE`은 펜싱 표와 다른 복구 inbox이며, 제한된 GetItem·UpdateItem 권한이 필요합니다. 잡 감시기·분류기·init 수신기가 준비된 뒤 `HOLD_EVIDENCE_REQUEST_TOPIC`에 전용 토픽을 설정합니다.
