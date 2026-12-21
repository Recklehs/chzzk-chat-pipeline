# 시스템 아키텍처

2026-09-22 로컬 작업 트리의 Kafka 기본 경로 기준. 이 문서는 구성과 코드 연결을 설명하며, 프로세스의 현재 실행 여부를 표시하지 않는다.

## 1. 전체 시스템 구성

실선은 기본 데이터·제어 흐름, 점선은 선택 기능 또는 관리용 연결이다.

```mermaid
flowchart TB
    CH["CHZZK<br/>방송 상태 API · 채팅 WebSocket"]
    USER["운영자 브라우저"]

    subgraph HOST["로컬 컴퓨터"]
        COL["Collector · Python 프로세스<br/>FastAPI + 채널별 비동기 수집 작업<br/>HTTP :8000"]
        SQL[("SQLite<br/>data/control.db<br/>채널 설정 · 모니터링 이력")]
        subgraph DOCKER["Docker Compose"]
            K["Kafka · 단일 브로커 / KRaft<br/>chzzk.events.raw<br/>호스트 :9092"]
            VOL[("kafka-data 볼륨<br/>Kafka 메시지 로그")]
            UI["Kafka UI<br/>HTTP :18080"]
        end
        SP["Spark · Python + JVM 프로세스<br/>Structured Streaming · local[*]<br/>로컬 5초 처리 주기"]
        BR[("Bronze Delta<br/>data/output/local/frames/bronze")]
        CP[("Checkpoint<br/>data/output/local/frames/checkpoint")]
        SS["Silver Spark · 별도 프로세스<br/>본문 펼치기 · 정제 · 검증 · 중복 처리"]
        SL[("Silver Delta · 6개 테이블<br/>data/output/local/frames/silver")]
        SC[("Silver checkpoint<br/>data/output/local/frames/silver_checkpoint")]
        GS["Gold DuckDB · 별도 Python 프로세스<br/>바뀐 분과 방송 회차만 다시 계산"]
        GL[("Gold Delta · 2개 테이블<br/>data/output/local/frames/gold")]
        GD["Gold 대시보드 · FastAPI 별도 프로세스<br/>HTTP :8001"]
    end

    USER -->|"채널 등록 · 제어 · 상태 조회"| COL
    CH -->|"방송 상태 · 채팅 프레임"| COL
    COL <-->|"설정 · 이력"| SQL
    COL -->|"Key: channel_id / Value: 원본 JSON bytes"| K
    K --> VOL
    K -->|"스트리밍 읽기"| SP
    SP -->|"수신 프레임 1개를 원문 그대로 1행 저장"| BR
    SP <-->|"처리 진행 위치"| CP
    BR --> SS
    SS --> SL
    SS <--> SC
    SL -->|"스트리밍 읽기"| GS
    SQL -->|"방송 회차"| GS
    GS --> GL
    GL -->|"deltalake 읽기"| GD
    COL -. "최근 60초 통계" .-> GD
    USER -->|"방송 분석 조회"| GD
    USER -.-> UI
    UI -. "Docker 내부 kafka:29092" .-> K
    REDIS[("Redis · 선택 구성<br/>대시보드 상태 캐시 / TTL 10초")]
    COL -. "상태 조회 캐시" .-> REDIS
```

- Collector 내부 모듈은 하나의 Python 프로세스에서 동작한다. 채널마다 별도 서버를 띄우지 않고 비동기 작업을 만든다.
- Kafka와 Kafka UI는 각각 Docker 컨테이너다. 기본 Compose에 Collector·Spark·Redis 컨테이너는 없다.
- Spark는 Collector와 별도로 시작하고 종료한다. 기본 실행 경로에 GCS와 Google 인증은 필요하지 않다.
- Collector 대시보드는 Collector의 메모리 통계를 보여준다. 파이프라인 결과(Gold)는 별도 Gold 대시보드(:8001)가 보여준다.

## 2. Collector 모듈 연결

아래 화살표는 호출 또는 데이터 전달 관계다. 각 박스는 독립 서비스가 아니라 코드 모듈/클래스다.

```mermaid
flowchart TB
    ENV[".env + .env.test / .env.prod"] --> CFG["env_profiles.py + config.py<br/>프로필 · 연결값 · AppSettings"]
    CFG --> ENTRY["chzzk_collector_server.py<br/>객체 생성 · 앱 조립"]
    ENTRY --> APP["collector/app.py<br/>FastAPI · 수명주기"]
    VIEW["templates/<br/>운영 대시보드"] <-->|"HTML / HTTP API"| APP

    subgraph CONTROL["collector/control.py"]
        STORE["ChannelStore<br/>SQLite 채널·이력 저장"]
        LIVE["LiveStatusClient<br/>CHZZK 방송 상태 조회"]
        COORD["MonitorCoordinator<br/>방송 상태 확인 · 수집 시작/중지"]
        COUNT["CmdCounter<br/>누적 · 최근 60초 · 채널별 통계"]
    end

    APP -->|"채널 명령 · 상태 조회"| COORD
    APP -->|"채널 설정 변경"| STORE
    COORD <--> STORE
    COORD --> LIVE
    COORD -->|"채널별 작업 관리"| RUN["collector/runtime.py<br/>토큰 · WebSocket · PING · 재연결"]
    RUN -->|"원본 프레임"| PUB["collector/publisher.py<br/>KafkaRawPublisher · send_and_wait"]
    PUB --> KAFKA["Kafka"]
    RUN -->|"발행 성공 후 통계 반영"| COUNT
    COUNT -->|"통계 스냅샷"| COORD
    APP -.-> CACHE["collector/redis/<br/>client · cache · keys"]
    RUN -.-> METRIC["collector/metrics.py<br/>카운터 · 지연시간 계측"]
    PUB -.-> METRIC
    METRIC -. "활성화 시 /metrics" .-> APP
```

| 모듈 | 책임 | 주요 경계 |
|---|---|---|
| [chzzk_collector_server.py](../chzzk_collector_server.py) | 기본 실행 진입점, 객체 조립 | `run_server.sh` → Uvicorn → `app` |
| [collector/app.py](../collector/app.py) | HTTP API, 템플릿, 시작·종료 | 채널 명령을 Coordinator/Store에 전달 |
| [collector/env_profiles.py](../collector/env_profiles.py), [config.py](../collector/config.py) | 프로필 선택, 설정 로딩 | `.env`와 선택 프로필 → `AppSettings` |
| [collector/control.py](../collector/control.py) | 채널 저장, 방송 조회, 작업 조율, 통계 | SQLite·CHZZK API·수집 작업 관리 |
| [collector/runtime.py](../collector/runtime.py) | 토큰 발급, WebSocket 연결/수신/PING/재연결 | 원본 발행 후 통계 갱신 |
| [collector/event_bus.py](../collector/event_bus.py) | 백엔드 이름 검증, 공통 계약 | Kafka가 기본, Pub/Sub는 명시적 선택 |
| [collector/publisher.py](../collector/publisher.py) | 백엔드 선택, 메시지 직렬화·발행 | 실제 수신 경로는 원본 bytes 재사용 |
| [collector/redis/cache.py](../collector/redis/cache.py) | 대시보드 상태 JSON 캐시 | Redis 미사용/장애 시 상태 직접 조회 |
| [collector/metrics.py](../collector/metrics.py) | 수신량, 발행 성공/실패, 지연 계측 | `METRICS_ENABLED=true`일 때 HTTP 노출 |
| [collector/templates/dashboard.html](../collector/templates/dashboard.html) | 채널 제어·수집 현황 화면 | `/dashboard/api/state`를 주기적으로 조회 |

주요 API: `POST/GET/DELETE /channels`, `PATCH /channels/{channel_id}/enabled`, `GET /stats`, `GET /dashboard`, `GET /dashboard/api/state`.

Kafka에는 WebSocket 프레임 한 개를 메시지 한 개로 보낸다. 프레임 안에 채팅 여러 건이 있으면 통계 건수는 Kafka 메시지 수보다 많을 수 있지만 Bronze는 프레임당 한 행이다. `10100`은 SQLite 연결 이력으로 처리하고 발행하지 않는다. `CmdCounter`는 메모리 상태이므로 Collector 재시작 시 초기화된다.

## 3. Spark 모듈과 데이터 처리

```mermaid
flowchart TB
    PROP["spark/conf/local.properties"] --> CFG["spark/config.py<br/>설정 검증 · 저장 경로 파생"]
    CFG --> SETTINGS["RuntimeSettings"]

    subgraph JOB["spark/kafka_raw_to_bronze.py"]
        SESSION["create_spark_session<br/>Spark + Delta + Kafka 커넥터"]
        SOURCE["create_stage_df<br/>Kafka readStream<br/>key · value · topic · partition · offset"]
        QUERY["create_streaming_query<br/>Delta writeStream · 로컬 5초"]
        FRAMES["spark/job.py · transform_raw_messages<br/>원문 보존 · cmd 및 수집 메타데이터 추출"]
    end

    SETTINGS --> SESSION
    SESSION --> SOURCE
    KAFKA["Kafka: chzzk.events.raw"] --> SOURCE
    SOURCE --> FRAMES
    FRAMES -->|"10100 제외"| QUERY
    QUERY --> BR[("Bronze Delta<br/>payload_json + cmd + 수집 메타데이터<br/>event_date 파티션")]
    QUERY <--> CP[("Checkpoint<br/>오프셋 · 배치 진행 정보")]
```

- [spark/kafka_raw_to_bronze.py](../spark/kafka_raw_to_bronze.py)가 기본 실행 진입점이다. `spark.run` 라이브러리 경로도 같은 `transform_raw_messages`를 사용한다.
- [spark/config.py](../spark/config.py)는 `app.bucket.uri=data/output/local/frames`에서 새 `bronze`, `checkpoint` 경로를 만든다. 기존 `data/output/local`의 채팅 테이블과 체크포인트는 보존한다.
- Kafka 메시지 한 개가 Bronze 한 행이다. `payload_json`은 원문을 그대로 보존하며 `bdy`가 배열·객체·빈 값이어도 저장한다. cmd 추출 실패 시 `cmd=null`로 남긴다. 새 Bronze 작업은 DLQ를 쓰지 않는다.
- `10100` 연결 응답은 SQLite 전용이다. 과거 Kafka에 남은 연결 응답도 Bronze에서는 제외한다.
- 최초 로컬 실행은 `earliest`로 Kafka에 남은 데이터를 읽는다. 이후에는 같은 새 체크포인트로 재시작하며, Delta의 직접 스트리밍 쓰기를 사용한다.
- 메시지별 행 분리, 이벤트별 타입·필수값 검증은 별도 Silver 작업에서 수행한다. Collector에서 JSON 파싱에 실패한 프레임은 현재 Kafka 발행 전 제외되므로 이 Bronze 보존 범위에 포함되지 않는다.

Silver의 실행 진입점은 [spark/bronze_to_silver.py](../spark/bronze_to_silver.py)다. 기존 설정과 Spark 세션을 재사용하며, 하나의 Bronze Delta 스트림과 `foreachBatch`로 여섯 출력 테이블을 갱신한다.

| 모듈 | 책임 |
|---|---|
| [spark/bronze_to_silver.py](../spark/bronze_to_silver.py) | 경로 검증, 로컬 writer 잠금, 파서 계약 고정, 연속/available-now 실행 |
| [spark/silver_parser.py](../spark/silver_parser.py) | 원본 배열 인덱스 유지, 엄격한 필드 검증, 유형 분류, 익명·프로필 처리, UTC/KST 시간 변환 |
| [spark/silver_store.py](../spark/silver_store.py) | 명시적 스키마, 원본·업무 키 비교, 충돌 격리와 기존 정상 행 제외, 멱등 MERGE |
| [spark/silver_native.py](../spark/silver_native.py) | 위 두 모듈의 규칙을 Spark 식으로 실행. 스트림이 쓰는 구현이며, 두 Python 모듈은 동일성 검사의 기준 답안 |

출력은 `chat_messages`, `donations`, `subscription_gifts`, `subscription_notifications`, `unclassified_events`, `quarantine`이다. 분석용 네 테이블과 미분류 테이블은 공통 컬럼을 각 행에 가진다. 통합 부모 테이블이나 집계는 만들지 않는다. [데이터 계약](silver-data-contract.md)에 행의 의미·필수값·키·품질 처리 규칙을 명시한다.

충돌 키를 quarantine에 먼저 저장한 뒤 관련 정상 행을 삭제하므로, 그 사이 장애가 나도 같은 배치 재시도로 제외를 완료한다. 여섯 테이블 전체의 원자적 커밋은 제공하지 않는다. Gold는 삭제 커밋이 지운 파일까지 읽어 그 분을 다시 계산하므로 다음 갱신에서 반영된다.

현재 Silver는 macOS/Linux 로컬 파일시스템의 단일 writer만 지원한다. 파싱·중복 판정은 Spark 식(VARIANT, join, groupBy)으로 executor가 나눠 처리하고 driver에는 행을 모으지 않는다. 같은 입력에서 Python 기준 구현과 결과가 같은지 `tests/check_silver_native.py`로 확인한다([결정 기록](decisions/2026-10-20-silver-native.md)). 계약 변경 시 새 출력과 체크포인트에서 Bronze를 다시 정제한다.

## 4. 보조 구성과 현재 범위

| 구성 | 코드/설정 | 위치와 역할 |
|---|---|---|
| Kafka + UI | [kafka/compose.yaml](../kafka/compose.yaml) | 단일 브로커와 관리 UI, Kafka 로그 볼륨 |
| 재생 벤치마크 | `collector/benchmark_input.py`, `benchmark_replay.py`, `benchmark_matrix.py` | 입력 생성 → 실제 수신·발행 코드 재생 → 반복 측정 |
| 관측 도구 | [kafka/compose.benchmark.yaml](../kafka/compose.benchmark.yaml) | 선택 실행: Prometheus·Grafana·cAdvisor·Kafka JMX exporter |
| Delta 유지보수 | [spark/delta_maintenance.py](../spark/delta_maintenance.py) | launchd로 매일 실행하는 보존기간/VACUUM 도구. properties 경로로 프레임 Bronze·Silver·Gold 테이블을 찾고, Gold는 보존 기간 1일, 나머지는 7일(로그 30일) |
| 컨테이너 이미지 발행 | [.github/workflows/docker-image.yml](../.github/workflows/docker-image.yml) | main push 시 Collector 이미지를 GHCR에 발행. 전체 시스템을 자동 배포하는 구성은 아님 |
| 선택·이전 경로 | Pub/Sub publisher/bootstrap/watcher, GCS용 dev/prod properties | 코드에 남아 있으나 현재 Kafka+로컬 기본 흐름에서는 사용하지 않음 |
| 호환 진입점 | `chzzk_control.py`, `kafka_raw_publisher.py` | collector 모듈을 재노출하는 얇은 파일 |

Gold의 실행 진입점은 [spark/silver_to_gold.py](../spark/silver_to_gold.py)다. Spark가 아니라 DuckDB로 계산하고 delta-rs로 쓰는 Python 프로세스다. 트리거마다 지난 갱신 뒤 Silver 분석용 네 테이블에 커밋된 파일에서 새 이벤트가 닿은 분을 찾고, 그 분과 진행 중이거나 Collector 기록이 바뀐 회차만 다시 집계해 `channel_minute_activity`(채널 × 1분)와 `broadcast_sessions`(방송 회차 1건)의 해당 행을 조건부 덮어쓰기로 교체한다. 같은 루프가 새 이벤트 없이도 회차 종료와 수집 공백을 반영한다. `--full`은 전체를 다시 계산한다. Gold만 DuckDB로 옮긴 이유는 [결정 기록](decisions/2026-11-08-gold-duckdb.md)에 있다. 방송 날짜는 회차 시작 시각의 KST 날짜다. 상세 규칙은 [Gold 계약](gold-data-contract.md), 방식을 고른 근거는 [결정 기록](decisions/2026-10-18-gold-live-refresh.md)에 있다.

현재 기본 파이프라인은 프레임 단위 Bronze, 이벤트 단위 Silver, 방송 지표 Gold까지 지원한다. Gold는 [dashboard/app.py](../dashboard/app.py)의 별도 FastAPI 대시보드가 `deltalake`로 직접 읽는다. Collector 대시보드에는 링크만 있고, 대시보드의 "지금 채팅 속도"는 Collector `/channels`의 최근 60초 통계다. 감정·키워드 분석은 아직 연결되어 있지 않다.

실행 순서는 [README의 빠른 시작](../README.md#빠른-시작)을 참고한다.
