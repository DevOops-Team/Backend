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
| `BACKEND_SETTINGS` | 내장 `default.json` | 큐 · 이미지 · Pod 자원 · 학습 옵션 · 체크포인트 · 업로드 상한 |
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

## 온프레미스 GPU 현황 (GPU-353)

`GET /api/admin/gpus`는 현재 Kubernetes 연결이 가리키는 온프레미스의 모든 Node와 모든 namespace의 Pod를 읽는다. NVIDIA `nvidia.com/gpu` 리소스 단위이며 MIG/time-slicing 등에서는 물리 카드 수와 같지 않을 수 있다. GPU 미등록이면 그 상태를 그대로 반환한다.

- `capacity`: 등록 총량, `allocatable`: kubelet이 노출한 할당 가능 총량.
- `requested`: Node에 배치된 비종료 Pod의 effective GPU 요청량. 일반 컨테이너 합계, init/재시작 sidecar 피크, overhead를 포함하며 requests가 없으면 limits를 사용한다. 완료/실패 및 아직 Node가 없는 Pod는 제외한다. 삭제 중인 비종료 Pod는 포함한다.
- `unallocated`: max(allocatable - requested, 0). Ready/cordon/taint/affinity/큐 정책을 평가한 스케줄 가능 수가 아니다. Ready와 cordon은 별도 필드다.
- `pods`: 예약을 소비하는 namespace/Pod/작업 ID/세대/요청량. 다른 namespace의 GPU 예약도 놓치지 않는다.

`GPU_METRICS_URL`은 Prometheus query API base URL이다. 온프레미스는 `http://172.30.0.35:9009/prometheus`(기존 Mimir)를 사용한다. Agent는 remote_write만 하므로 query 대상으로 쓰지 않는다. `GPU_CLUSTER` 기본값은 `onprem-manager`이며 반드시 Node 조회 클러스터와 일치해야 한다. 서버가 DCGM 4종과 클러스터 라벨을 고정하고 브라우저가 임의 query/URL을 전달하지 않는다.

GPU UTIL/FB_USED/FB_FREE/GPU_TEMP를 node + UUID + GPU index로 연결한다. 120초보다 오래된 값·비정상 값은 null이며 수집 오류/부분 누락은 metricsStatus로 구분한다. 다른 클러스터와 현재 존재하지 않는 노드의 센서 데이터는 제외한다. Node/Pod 조회 실패는 502, 센서 조회 실패는 실제 리소스 현황과 metricsStatus=error를 반환한다.

**적용 순서:** Gitops Backend 읽기 전용 ClusterRole/Binding·ConfigMap → Backend → Frontend. nodes/pods list만 추가하며 secret/exec/변경 권한은 없다. GPU 없는 VM에 드라이버나 가상 GPU 리소스를 만들지 않는다. 실제 GPU 노드 추가 시 NVIDIA device plugin 및 DCGM Exporter의 annotation scrape(node, cluster=onprem-manager)를 별도 구성한다.

사건 API HTTP 404는 해당 라우트가 없는 구 Backend 배포 여부를 먼저 확인한다. GPU-352 DB 016이 없으면 배포 후 DB 조회는 502로 실패한다. 실패를 빈 목록/목업으로 숨기지 않는다.
