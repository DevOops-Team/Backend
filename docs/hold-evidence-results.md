# HOLD 관리

현재 구현은 PostgreSQL projection 조회 + Kafka 요청/결과입니다. Backend가 recovery DynamoDB를 직접 읽거나 갱신하지 않습니다.

[통합 계약과 배포 조건](hold-kafka-contract.md)을 참고하세요. S3 수정 검증과 스트래글러 용량·현재 지연 확인은 운영자 진술로 남기며 복컨의 검증을 생략하지 않습니다.
