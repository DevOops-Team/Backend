# 일반 사용자·운영자 로그인

Backend가 PostgreSQL 계정과 세션을 검증한다. `/api/admin/*` 조회·조치 모두 세션이 필수다.
Frontend `/login`에서 로그인하면 서버가 확인한 role이 `user`인 계정은 `/trainings`, `operator`는 `/admin`으로 이동한다. nginx는 `/admin` 요청마다 Backend `/api/auth/operator-session`을 확인하고 일반 사용자 세션은 403으로 차단한다. `/api/auth/session`은 두 역할의 신원을 반환한다.
기존 Basic 인증·gateway Bearer·X-Hold-Operator로 로그인하지 않는다. HOLD의 HMAC 서명용 내부 토큰은 기존대로 서버에만 둔다.

## 계정·권한 준비

기존 gpuf_data를 쓰되 `data` 스키마 및 `backend_ro`의 권한은 변경하지 않는다.
관리 권한의 별도 접속 문자열을 `OPERATOR_ADMIN_DATABASE_URL`에 주입하고 다음을 실행한다:

```sh
go run ./cmd/operator-admin --initial
# 비밀번호 변경: go run ./cmd/operator-admin admin
# 일반 사용자 계정 등록/변경 (비밀번호는 터미널에서 숨겨 입력)
go run ./cmd/operator-admin --role user <username>
```

초기 등록은 요청한 admin 계정을 bcrypt 해시로 1회 등록하며 기존 계정을 덮어쓰지 않는다. 비밀번호를 바꿀 때는 --initial 대신 admin을 주고 터미널 Password/Confirm password에 입력한다. 비밀번호는 명령행 인자·로그·SQL 파일·Git에 넣지 않는다.
명령은 service_auth 스키마를 생성하고 bcrypt(cost 12) 해시만 저장한다. 기존 계정을 갱신하면 버전을 올려 이전 세션을 무효화한다.
런타임 전용 DB 역할(예: backend_auth)은 별도로 만들고 다음 권한만 부여한다. 비밀번호는 운영 Secret에서 관리한다.

```sql
GRANT USAGE ON SCHEMA service_auth TO backend_auth;
GRANT SELECT ON service_auth.users TO backend_auth;
-- Public signup may insert only these columns. role remains the user default.
GRANT INSERT (username, password_hash) ON service_auth.users TO backend_auth;
GRANT UPDATE (failed_attempts, locked_until) ON service_auth.users TO backend_auth;
GRANT SELECT, INSERT, DELETE ON service_auth.sessions TO backend_auth;
```

Backend에 `OPERATOR_DATABASE_URL` Secret을 주입한다. 관리자 DSN은 런타임에 주입하지 않는다.
기존 `PG*`는 데이터 읽기 전용 접속이고 그대로 둔다. auth 풀은 replica당 최대 3개 연결이다.
`ALLOWED_ORIGIN`은 브라우저가 쓰는 정확한 HTTPS origin(예: https://devoops.site)과 같아야 한다.
설정이 없거나 DB 장애가 나면 관리자 접근은 503으로 차단된다. 일반 학습 경로는 영향받지 않는다.

## 세션·운영

- 256bit 임의 토큰, DB에는 SHA-256 해시만 저장. 8시간 만료. 매 요청 DB에서 현재 계정·role·disabled·version 확인.
- Secure/HttpOnly/SameSite=Strict 쿠키. localStorage와 응답 JSON에 토큰 없음.
- 로그인·로그아웃·관리자 변경 요청은 Origin 일치 필수. 요청의 사용자명 헤더를 신뢰하지 않음.
- 계정별 실패 5회 후 5분 잠금. replica 공통 DB에서 원자적으로 갱신한다. 보안 프록시의 IP별 제한을 추가할 수 있다.
- `UPDATE service_auth.users SET disabled=true,version=version+1 WHERE username=...`로 즉시 차단.
- 운영 DB 관리자가 주기적으로 `DELETE FROM service_auth.sessions WHERE expires_at <= now()`를 실행해 만료 세션 정리.
- localhost:5173 개발에서만 `OPERATOR_COOKIE_INSECURE=true` 허용. 운영은 HTTPS 필수.

## 적용 순서 및 확인

1. 관리자 CLI의 스키마 마이그레이션으로 기존 operator 전용 role CHECK를 user/operator로 변경하고 계정을 준비한다. 런타임 DSN으로 DDL을 실행하지 않는다. 기존 운영자 역할은 유지한다.
2. Backend 이미지와 OPERATOR_DATABASE_URL/ALLOWED_ORIGIN 적용. 로그인 세션 및 비로그인 API 401 확인.
3. Frontend 이미지 적용. 운영자 로그인 → `/admin`, 일반 사용자 로그인 → `/trainings`, 로그아웃 → `/login` 확인. 일반 사용자 세션의 `/admin`·`/api/admin/*` 403도 확인.
4. 잘못된 비밀번호, 직접 `/admin`, 직접 `/api/admin/*`, 만료·삭제 세션과 DB 장애 차단 확인.
5. HOLD API의 actor가 세션의 운영자이고, 기존 HMAC·조치 조건 검증은 유지되는지 확인.

이 변경은 운영 Secret/DB 계정을 자동 생성하거나 운영 클러스터에 배포하지 않는다. 기존 GitOps Basic auth Secret mount는 불필요해지며 별도 정리할 수 있다.

## 범위

일반 사용자 계정은 /register → POST /api/auth/register로 생성할 수 있다. 운영자 계정·운영자 추가·역할 변경은 root 전용 사용자 관리 API 또는 관리 CLI로 처리한다. 계정별 학습 데이터 분리·학습 API 로그인 강제는 포함하지 않는다. 기존 공개 학습 경로의 정책은 유지한다. HTTP 입력의 role은 권한에 사용하지 않으며, 역할 변경은 version 증가로 기존 세션을 무효화한다. Frontend의 새 역할 UI 전에 Backend와 DB CHECK 마이그레이션을 적용한다. 구버전 Backend는 operator-session 경로가 없어 새 nginx가 관리자 페이지를 안전하게 차단할 수 있으므로 Backend 먼저 배포한다.


## 간단 회원가입

- 입력은 username, password, password_confirmation 세 필드다. 아이디는 기존 계정 형식(영문·숫자·._@-, 1~64자), 비밀번호는 8자 이상·UTF-8 72바이트 이하이며 확인 값이 같아야 한다.
- 서버는 같은 Origin만 허용하고 알 수 없는 필드(예: role)는 거부한다. 항상 user 역할이며 기존 아이디는 409로 끝내고 비밀번호·역할·세션을 변경하지 않는다.
- bcrypt cost 12 해시만 저장한다. 복제본당 동시 해시 두 건을 초과하면 429와 Retry-After를 반환한다.
- 201 응답 뒤 로그인한다. 회원가입은 세션을 발급하지 않고 비밀번호·토큰을 응답하지 않는다.
- 배포 전 관리자 CLI의 Migrate 실행으로 role 기본값을 user로 갱신하고 위 INSERT(username,password_hash) 권한을 런타임 역할에 부여한다. role·permission 변경에 필요한 최소 열 권한만 런타임 역할에 부여한다. is_root 쓰기 권한과 관리자 DSN은 런타임에 부여하지 않는다. 기본값이 user가 아니면 가입 트랜잭션을 롤백한다.


## root 및 하위 운영자 권한

로그인 role은 기존 `user/operator`를 유지한다. `isRoot=true`는 DB에서 검증한 최상위 권한이며, 사용자명이나 브라우저의 role/root 입력으로 만들지 않는다. 기존의 활성 `admin/operator`만 마이그레이션에서 root로 승격한다. 비밀번호는 변경하지 않는다. 같은 이름의 일반 사용자나 비활성 계정은 자동 승격하지 않는다.

- root(`admin`): 운영 기능과 사용자·하위 운영자의 생성, 역할·권한·활성 상태 변경. root 자신은 HTTP에서 강등·비활성화할 수 없다.
- 하위 운영자 `read`: `/api/admin/*` 조회.
- 하위 운영자 `write`: 조회 + POST/PUT/PATCH 조치·수정.
- 하위 운영자 `all`: write + DELETE. **all도 사용자 계정·권한 변경은 불가**.
- 일반 사용자 `user`: 관리자 API 불가. 기존 일반 학습 API 정책·학습 작업 소유권 모델은 이번 변경에서 바꾸지 않는다.

기존 하위 운영자의 기본 권한은 read다. 필요한 권한을 root가 명시적으로 지정한다. 계정 변경은 version CAS와 root 행 재검증을 한 트랜잭션에서 처리한다. 변경된 계정의 세션을 삭제하고 version을 증가시킨다. HTTP 변경 이력은 account_audit에 남기며 비밀번호/해시는 기록하지 않는다.

### 배포 전 1회 (관리 DB 접속이 가능한 master1 등)

`OPERATOR_ADMIN_DATABASE_URL`에는 기존 관리자 접속 문자열을 주입한다. `backend_auth`는 **예시**이므로 실제 OPERATOR_DATABASE_URL의 비관리 런타임 DB 역할명으로 바꾼다. 런타임에 관리자 DSN을 주입하지 않는다.

```sh
go run ./cmd/operator-admin --migrate --runtime-role backend_auth
```

이 단계가 기존 admin 세션을 무효화할 수 있으므로 다시 로그인한다. 마이그레이션·열 권한 반영 → Backend 배포 → Frontend 배포 순이다. 새 스키마가 없으면 로그인은 503으로 안전하게 실패한다. data 스키마와 backend_ro는 변경하지 않는다.

### 요청한 하위 계정 1회 등록

```sh
go run ./cmd/operator-admin --create-only --role operator --permission all admin_songyi
```

Password/Confirm password에 요청한 비밀번호를 숨김 입력한다. 이 명령은 기존 admin_songyi를 덮어쓰거나 비밀번호를 초기화하지 않는다. bcrypt 해시만 DB에 저장한다. 비밀번호를 명령행·Git·PR·스크립트에 넣지 않는다. 배포 후 root 로그인 → 사용자 관리 → 계정 추가에서도 같은 작업을 할 수 있다.

코드 머지만으로 운영 DB 계정이 만들어지는 것은 아니다. 1회 마이그레이션·런타임 GRANT와 계정 등록 실행 결과를 별도로 확인한다.
