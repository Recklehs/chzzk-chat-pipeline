# CHZZK Collector → Kafka → Spark Local Bronze Spec

## 목표

- collector는 채널 모니터링, HTTP 기반 채널 제어, raw 이벤트 발행만 담당한다.
- collector의 이벤트 백엔드는 Kafka다.
- Spark는 별도 수동 실행 런타임으로 유지하며, 현재는 Kafka raw topic만 읽어 Bronze / Dead Letter Delta를 적재한다.
- 기본 `pipeline/conf/local.properties`는 `data/output/local` 아래에 적재한다.
- collector 실행 프로필은 루트 `.env` 의 `APP_ENV=test|prod` 로 고르고 실제 연결값은 `.env.test` 또는 `.env.prod` 에서 읽는다.

## 아키텍처

### 실시간 수집 경로

- `collector/server.py`
- `collector/app.py`
- `collector/runtime.py`
- `collector/publisher.py`

### 처리 단계

1. CHZZK live status polling으로 방송 상태를 확인한다.
2. 방송이 `OPEN` 인 채널만 WebSocket에 연결한다.
3. 수신한 raw frame 전체를 compact JSON UTF-8 bytes 로 이벤트 버스에 발행한다.
4. publish 성공 후 통계를 반영한다.
5. Spark는 별도로 Kafka raw topic을 소비해 Bronze / Dead Letter 출력을 갱신한다.

## Collector 런타임 계약

### 채널 제어

- 공식 제어 인터페이스는 HTTP API와 dashboard다.
- `POST /channels`
- `PATCH /channels/{channel_id}/enabled`
- `DELETE /channels`
- `GET /channels`
- `GET /stats`
- `GET /dashboard`

### Kafka 계약

- topic: `KAFKA_TOPIC`
- key: `channel_id`
- value: compact JSON UTF-8 bytes
- payload: CHZZK WebSocket raw frame 전체

## Env 프로필 계약

- 루트 `.env`
  - `APP_ENV=test|prod`
  - `HOST`
  - `PORT`
  - `EVENT_BUS_BACKEND=kafka` (생략 가능, 다른 값은 오류)
- `.env.test`
  - Kafka 개발 연결값
- `.env.prod`
  - Kafka 운영 연결값
- 로컬 Kafka 브로커와 UI는 `kafka/compose.yaml` 로 별도 실행할 수 있다.

## Spark 계약

- `pipeline/bronze/kafka_raw_to_bronze.py` 가 Kafka raw topic을 읽는다.
- 기본 base 경로: `data/output/local/frames` (`app.bucket.uri`는 로컬 경로도 지원한다.)
- Bronze: `<base>/bronze`
- Dead Letter 설정은 호환용으로 유지하지만 새 Bronze 작업은 쓰지 않는다.
- Checkpoint: `<base>/checkpoint`
- 수신 프레임 한 개를 `payload_json` 한 행으로 보존한다. `bdy` 배열 분리와 상세 검증은 이후 Silver에서 수행한다.
- Bronze 컬럼은 `channel_id`, `cmd`, `payload_json`, `topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at`, `event_date`다.
- 본문 형식과 무관하게 저장하고 cmd 추출 실패는 null로 둔다. `10100`은 SQLite 연결 기록으로 처리하며 Bronze에서 제외한다.
- 최초 로컬 실행은 Kafka에 남은 데이터부터 읽고, 기존 채팅 단위 테이블과 체크포인트는 수정하지 않는다.

## 검증 체크리스트

- [ ] 앱 startup 시 선택된 raw publisher가 시작된다.
- [ ] 단일 frame은 raw bus 1회 publish + stats 1건으로 반영된다.
- [ ] batch frame은 raw bus 1회 publish + stats batch item 수로 반영된다.
- [ ] raw publish 실패 시 stats가 증가하지 않고 수신 루프가 종료된다.
- [ ] dashboard와 채널 제어 API는 로그인 없이 사용할 수 있다.
- [ ] Spark는 Kafka raw topic을 읽어 Bronze / Dead Letter를 적재한다.
