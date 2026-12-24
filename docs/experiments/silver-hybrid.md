# 실험: 작은 배치는 Python, 밀린 배치만 Spark (F)

2026-12-24, 클라우드 컨테이너, 합성 데이터. 상태: **가설 지지, 병합 전 Mac에서 확인 필요**

## 가설

평소 Silver 배치는 수십 프레임인데 `native.py`는 배치 크기와 상관없이 계획과 코드 생성에 몇 초를 쓴다. 작은 배치를 Python 구현(`store.py`)으로 처리하면 10초 주기 안에 들어온다. 밀린 배치는 지금처럼 `native.py`가 처리해 메모리 이점을 지킨다.

Mac의 2026-10-21 로그에서는 배치 중앙값이 45프레임, 최대 139프레임(밀린 배치 하나 제외)이었고, 체크포인트에 남은 마지막 101개 배치의 중앙값이 12.0초로 주기를 넘겼다.

## 바꾼 것

- `bronze_to_silver.py`: 배치가 2,000프레임 이하면 `store.write_batch`, 넘으면 `native.write_batch`.
- `store.py`: 출처 키로 기존 행을 찾을 때 배치의 오프셋 범위만 읽고, 새 행은 MERGE 대신 추가로 쓴다.
- `parser.py`: 아래 "찾은 버그"를 고쳤다.

## 방법

`benchmarks/experiments/silver_bench.py`. 실제 설정, 세션, 스트림으로 45프레임씩 30배치를 넣고 앞 10개는 워밍업으로 뺐다. 컨테이너 속도가 시간대에 따라 크게 흔들려, main과 이 브랜치를 **동시에** 코어 2개씩 나눠 돌렸다.

## 결과

| 이미 쌓인 양 | main 중앙값 | 이 브랜치 중앙값 | 10초 넘은 배치 (main / 브랜치) |
|---|---:|---:|---:|
| 25만 프레임 | 18.6초 | **8.6초** | 20/20, 4/20 |
| 100만 프레임 | 22.0초 | **8.9초** | 20/20, 6/20 |

전환 기준인 2,000프레임짜리 배치(25만 프레임이 쌓인 상태, 12배치 중 앞 5개 제외)에서도 23.4초 대 12.0초로 이 브랜치가 빨랐다. 기준을 더 올릴 여지는 있지만, Python 구현은 배치를 driver에 모으므로 재지 않은 크기까지 올리지 않았다.

절대 시간은 느린 클라우드 코어 2개의 값이다. Mac에서 몇 초가 될지는 재야 안다. 비율이 그대로라면 12초가 5초대다.

`store.py`를 고치기 전에는 18.3초에서 10.4초로 줄었다. 그때 시간의 40%는 MERGE, 33%는 기존 행 조회였다.

## 결과가 같은지

- `tests/check_silver_native.py`: 파싱 6,575건과 쓰기 시나리오 6개에서 두 구현의 테이블이 모두 같다. 두 구현이 번갈아 같은 테이블에 쓰게 되므로 이 검사는 이제 운영 조건이다.
- `tests/check_silver.py`: 격리 직후 장애, 테이블 두 개 사이 장애, 재시작을 두 구현 모두로 확인한다.

### 찾은 버그

깨진 이모지(짝 없는 서로게이트, `\ud800`)가 든 프레임이 다시 들어오면 Python 구현이 **멀쩡한 행을 `SOURCE_KEY_CONFLICT`로 격리하고 지웠다.** 저장된 값과 메모리의 값이 달랐기 때문이다. main은 `native.py`만 쓰므로 이 문제가 없다. 파서가 Spark와 똑같이 `?`로 바꾸게 고치고 검사에 넣었다. `NaN`도 두 구현이 똑같이 거부한다.

## 한계

- 중복과 충돌이 거의 없는 합성 데이터로 쟀다.
- 업무 키(후원, 구독 선물)는 오프셋으로 좁힐 수 없어 그 두 테이블은 계속 전부 읽는다.
- 규칙을 바꿀 때 두 구현을 함께 고쳐야 하는 부담은 전에도 있었지만, 이제 틀리면 바로 운영 데이터에 드러난다.

## Mac에서 확인하기

실행 중인 수집에 영향이 없게 작업 폴더를 따로 만든다. 합성 데이터만 쓴다.

```bash
git fetch origin
git worktree add ../chzzk-base origin/exp/base            # main + 측정 도구
git worktree add ../chzzk-hybrid origin/exp/silver-hybrid
cd ../chzzk-base
python -m benchmarks.experiments.silver_bench prepare --base ../bench/s250k --frames 250000
python -m benchmarks.experiments.silver_bench run --base ../bench/s250k --batches 30 --warmup 10
cd ../chzzk-hybrid
python -m benchmarks.experiments.silver_bench run --base ../bench/s250k --batches 30 --warmup 10
```
