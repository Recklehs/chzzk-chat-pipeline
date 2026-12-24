# 실험: 밀린 Bronze를 나눠 받기

2026-12-24, 클라우드 컨테이너(실행마다 2코어), 합성 Bronze, driver 메모리 1GB(지금 기본값). 상태: **가설 지지, 병합 전 검토 필요**

## 가설

Silver가 꺼져 있는 동안 Bronze가 쌓이면 다시 켤 때 전부 한 배치로 들어온다. `maxBytesPerTrigger`로 나눠 받으면 얼마나 쌓였든 driver 1GB로 따라잡는다. README는 "한 배치로 받아도 메모리를 늘릴 필요가 없다"고 적었으므로, 그 말이 맞다면 이 실험은 차이를 보이지 않아야 한다.

## 방법

`benchmarks/experiments/silver_backlog.py`. 빈 Silver와 새 체크포인트로 Bronze 전체를 `availableNow`로 처리하고, 끝났는지, 걸린 시간, GC 시간을 적는다. 합성 프레임은 CHZZK 프레임 모양이고 크기는 100만 프레임에 407MB다.

## 결과

| 밀린 양 | 제한 | 결과 | 배치 수 | 시간 |
|---|---|---|---:|---:|
| 25만 프레임 | 없음 | 끝남 | 1 | 232초 |
| 25만 프레임 | 64m | 끝남 | 2 | 247초 |
| 100만 프레임 | 없음 | **메모리 부족으로 실패** | 0 | 1,063초 뒤 실패 |
| 100만 프레임 | 32m | 끝남 | 13 | 1,383초 |
| 100만 프레임 | 64m | **끝남** | 7 | 911초 |

25만 프레임 두 줄은 동시에 돌린 쌍이다. 100만 프레임의 64m는 다른 시간에 재서 시간끼리 비교할 수는 없고, 끝났는지만 본다. 실패는 한 번 확인했다.

- 25만 프레임은 제한 없이도 끝난다. README의 설명은 이 크기까지만 맞다. Mac 로그에 남은 가장 큰 배치는 122,236프레임이었다.
- **100만 프레임을 한 배치로 받으면 `No enough memory for aggregation`으로 멈춘다.** Spark는 시작한 배치의 범위를 체크포인트에 먼저 적으므로, 다시 켜도 같은 범위를 다시 시도한다. 이미 이렇게 멈춘 뒤에 제한을 켜면 그 배치에는 적용되지 않아 한 번은 `--driver-memory`를 늘려야 한다(Spark 동작에서 추론했고 재지는 않았다). 그래서 미리 켜 두는 편이 낫다.
- 나눠 받으면 끝난다. 25만 프레임에서 치르는 비용은 6%였다.

Mac 로그의 2026-10-21 수집량(10초 배치에 약 45프레임)으로 계산하면 100만 프레임은 약 2.6일치다.

## 설정과 한계

- `app.silver.maxBytesPerTrigger`. `pipeline/conf/local.properties`에 64m로 켰다. 키를 지우면 예전처럼 제한이 없다.
- 부드러운 제한이다. 파일 하나가 제한보다 크면 그 파일은 한 번에 온다. 지금 Bronze 파일은 자동 병합 크기(16MB) 안팎이라 문제없다.
- 합성 데이터라 중복과 충돌이 거의 없다. 충돌이 많은 데이터는 메모리를 더 쓸 수 있다.

## 다시 실행

```bash
python -m benchmarks.experiments.silver_bench prepare --base data/bench/s1m --frames 1000000
python -m benchmarks.experiments.silver_backlog --bronze data/bench/s1m/bronze
python -m benchmarks.experiments.silver_backlog --bronze data/bench/s1m/bronze --limit 64m
```
