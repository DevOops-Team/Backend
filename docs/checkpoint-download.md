# 체크포인트 행 다운로드 (GPU-385)

GET /api/jobs/{id}/checkpoints/{generation}/{step}/download

기존 승인 체크포인트 검증과 파일 URL 검증을 재사용한다. 파일이 하나면 기존 S3 presigned URL로 302, 여러 파일이면 모두 포함한 ZIP을 스트리밍한다. ZIP은 압축하지 않아 모델 가중치의 CPU·메모리 사용을 줄이며, 파일 전체를 서버 메모리나 임시 디스크에 모으지 않는다.

다중 파일 ZIP은 Backend를 통해 전송되므로 동시 다운로드 시 Backend·프록시 연결과 대역폭을 사용한다. 기존 파일별 다운로드는 그대로 S3에서 직접 받는다.

모든 ZIP 경로는 상대 경로·중복·체크섬 형식을 검증한다. 각 파일의 크기 및 제공된 SHA-256이 일치해야 ZIP의 중앙 디렉터리를 완료한다. 중간 오류는 유효한 ZIP으로 완료하지 않으며 X-Archive-Error: download-incomplete 트레일러를 남긴다. 서명 URL과 스토리지 오류 원문은 로그에 남기지 않는다. 클라이언트 연결 종료는 S3 요청 컨텍스트에 전파된다.

배포 순서: Backend 다운로드 경로 배포 → Frontend 체크포인트 행 아이콘 배포. DB·GitOps 설정 변경은 없다.
