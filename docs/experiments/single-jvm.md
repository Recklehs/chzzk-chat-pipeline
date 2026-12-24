# 실험: Bronze와 Silver를 한 JVM에서 실행 (D)

2026-12-24, 클라우드 컨테이너, 실제 Kafka 4.2.0, 합성 프레임 초당 5개. 상태: **가설 지지, 병합 전 검토 필요**

## 가설

Bronze와 Silver는 Spark 프로세스를 따로 띄워 JVM 메모리를 두 번 낸다. 한 드라이버에서 두 스트림을 돌리면 지연을 늘리지 않고 메모리가 절반 가까이 준다. 16GB Mac mini나 무료 VM에서는 이 차이가 크다.

## 바꾼 것

`pipeline/bronze_and_silver.py`를 새로 추가했다. 기존 두 스크립트와 같은 설정, 경로, 체크포인트를 써서 언제든 서로 바꿔 실행할 수 있다. Silver는 세션 시간대가 UTC여야 하고 Bronze의 `event_date` 파티션은 컴퓨터 시간대를 따르므로, Bronze는 자기 시간대를 가진 별도 세션에서 돈다.

## 방법

`benchmarks/experiments/single_jvm.py`. 같은 Kafka 토픽을 두 방식이 동시에 읽고, 각각 코어 2개를 쓴다. 10분 동안 돌려 프로세스 트리 전체(Python과 JVM)의 PSS를 5초마다 재고 뒤쪽 절반의 중앙값을 적었다. 코어 배정을 바꿔 한 번 더 쟀다. 지연은 Kafka 시각부터 그 행을 쓴 배치가 시작한 시각까지다.

## 결과

| | 두 프로세스 | 한 JVM |
|---|---:|---:|
| 메모리 중앙값, 1차 / 2차 | 2,918MB / 2,910MB | **1,561MB / 1,496MB** |
| 메모리 최대, 1차 / 2차 | 3,248MB / 3,107MB | 1,703MB / 1,689MB |
| Bronze 지연 중앙값, 1차 / 2차 | 2.5초 / 2.4초 | 2.5초 / 2.4초 |
| Silver 지연 중앙값, 1차 / 2차 | 19.0초 / 14.9초 | 14.5초 / 11.8초 |
| Silver 배치 간격 중앙값, 1차 / 2차 | 19.8초 / 17.4초 | 16.9초 / 13.7초 |

메모리는 약 1.4GB(47~49%) 줄었고 지연은 늘지 않았다. Silver는 두 번 다 오히려 빨랐다. JVM 하나가 코어 2개를 나눠 쓰는 편이 유리했을 수 있지만 까닭은 확인하지 않았다. 두 방식의 Bronze 3,000행과 Silver 채팅 5,184행은 개수가 같다.

두 방식 모두 driver 메모리는 기본값 1GB다.

## 한계

- 10분, 새 테이블에서 쟀다. 하루 이상 돌렸을 때와 테이블이 커졌을 때의 힙 사용은 재지 않았다.
- 한쪽 스트림이 죽으면 프로세스가 끝나 다른 쪽도 멈춘다. Kafka와 체크포인트가 있어 데이터는 남지만, 지금은 Silver가 죽어도 Bronze는 계속 쌓인다. 자동 재시작과 함께 써야 한다.
- 밀린 Silver 배치가 1GB 힙을 채우면 Bronze도 영향을 받는다. `exp/silver-batch-limit`와 함께 쓰는 편이 안전하다.
- 측정 도구는 `/proc`을 쓰므로 Linux에서만 돈다. Mac에서는 활성 상태 보기에서 `java`와 `python` 메모리를 더해 비교한다.

## 다시 실행

```bash
python pipeline/bronze_and_silver.py --properties-file pipeline/conf/local.properties   # 기존 두 프로세스를 먼저 끈다
python -m benchmarks.experiments.single_jvm --kafka-home <Kafka 4.2.0 폴더> --minutes 10  # Linux
```
