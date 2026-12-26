# 모니터링

문제가 났을 때 지표로 **언제 어느 단계가** 이상해졌는지, 로그로 **왜** 그랬는지 찾는다.

```text
파이프라인 기기                                모니터링 기기
/metrics (8000, 9101~9103) ─┐
LOG_DIR/<단계>.log ─────────┴→ Alloy ──→ Prometheus, Loki ──→ Grafana
```

보내는 쪽만 바뀌므로 파이프라인을 다른 기기로 옮겨도 모니터링 기기 설정은 그대로 둔다.

## 켜는 방법

1. 파이프라인을 실행하는 셸마다 `LOG_DIR`을 지정한다. Collector는 `.env.test`나 `.env.prod`에 적어도 된다. 비워 두면 파일을 만들지 않는다. 파일은 단계별 20MB × 6개까지만 남는다.

   ```bash
   export LOG_DIR="$PWD/data/logs/json"
   ```

2. Collector 지표는 `METRICS_ENABLED=true`로 켠다(:8000). Bronze(:9101), Silver(:9102), Gold(:9103)는 `app.metrics.host`가 있으면 켜지며 `local.properties`의 기본값은 `127.0.0.1`이다. 포트가 이미 쓰이고 있으면 경고만 남기고 데이터 처리는 계속한다.
3. 같은 기기에서 [Alloy](https://grafana.com/docs/alloy/latest/)를 실행한다.

   ```bash
   LOG_DIR="$PWD/data/logs/json" LOKI_URL=http://<모니터링 기기>:3100 PROMETHEUS_URL=http://<모니터링 기기>:9090 \
     alloy run observability/alloy.config
   ```

   Prometheus는 `--web.enable-remote-write-receiver`로 실행해야 한다. Loki와 Prometheus에는 로그인이 없으므로 인터넷이나 공용 네트워크에 열지 말고 Tailscale 같은 사설망 주소에만 연다.
4. Grafana에서 `observability/grafana-dashboard.json`을 가져온다.

## 지표

| 지표 | 뜻 | 볼 때 |
|---|---|---|
| `up{job="chzzk"}` | 프로세스가 응답하는가 | 0이면 죽음 |
| `chzzk_stage_last_success_timestamp_seconds` | 마지막으로 성공했거나 할 일이 없던 시각 | 2분 넘게 안 바뀌면 멈춤. 채팅이 없어도 갱신된다 |
| `chzzk_stage_last_duration_seconds` ÷ `chzzk_stage_interval_seconds` | 처리 시간 ÷ 주기 | 1을 계속 넘으면 밀림 |
| `chzzk_raw_publish_failures_total` | Kafka 발행에 실패해 유실된 프레임 | 0이 아니면 유실. **최솟값**이다 |
| `chzzk_bronze_missing_offsets_total` | Bronze가 읽은 Kafka 번호 구간에서 빠진 수 | 0이 아니면 유실 |
| `chzzk_stage_frames_total` | 단계별 처리 프레임 수 | 같은 구간의 Bronze와 Silver가 같아야 한다 |
| `chzzk_connect_failures_total` | 채널 정보·토큰을 못 받아 연결하지 못한 횟수 | 늘면 치지직 API 확인 |

빠진 번호는 Collector가 Kafka 트랜잭션을 쓰지 않고 토픽을 압축(compaction)하지 않는다는 전제로 센다. 둘 중 하나를 켜면 유실이 없어도 번호가 비어 이 값이 늘어난다. 처음 읽는 파티션은 시작 번호가 없어 그 배치에서는 세지 않는다.

치지직과 연결이 끊긴 동안, 또는 Kafka 전송이 막힌 동안 지나간 프레임은 받은 적이 없어 셀 수 없다.

## 로그

한 줄이 JSON 하나다. 공통 키는 `ts`, `level`, `stage`, `message`이고, 오류에는 `error_type`, `error`, `traceback`이 붙는다. 상황에 따라 `channel_id`, `batch_id`가 붙는다. 해석에 실패한 프레임은 채팅 내용과 사용자 ID가 들어 있을 수 있어 크기만 남긴다.

```logql
{job="chzzk", stage="silver", level="ERROR"} | json | batch_id="42"
```

JVM이 강제 종료되면(메모리 부족 등) Python이 로그를 남기지 못할 수 있다. 이때는 `up`이 0으로 바뀐 시각과 터미널 출력을 본다.

## 장애를 재현해 확인한 결과 (2026-12-26, 클라우드 리눅스)

실제 Kafka·Spark·Delta에 가짜 치지직 서버를 붙이고 Grafana에서 원인을 찾았다.

| 재현한 장애 | 지표 | 로그 |
|---|---|---|
| Kafka를 약 1분 끔 | Bronze의 마지막 성공이 오래됨, 발행 실패 1건 | Collector: 채널과 발행 오류. 두 번 중 한 번은 Bronze가 `Timeout of 60000ms expired`로 종료 |
| Silver의 데이터 파일이 사라짐 | Silver `up` 0 | 배치 번호와 없어진 파일 경로(`FILE_NOT_EXIST`) |

Kafka를 다시 켜도 종료된 Bronze는 스스로 돌아오지 않는다. 자동 재시작은 아직 없다.
