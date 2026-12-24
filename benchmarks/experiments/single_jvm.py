"""Memory and freshness of Bronze + Silver as two processes and as one, fed by the same Kafka topic at the same time.

python -m benchmarks.experiments.single_jvm --kafka-home DIR [--minutes 8] [--rate 5] [--cores-two 0,1 --cores-one 2,3]

Memory is PSS over each variant's process tree (Python and JVM), sampled every 5 s and reported for the second half.
Freshness is taken from the tables: Kafka time to the start of the Bronze and of the Silver batch that wrote the row.
Linux only (/proc).
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import time

from benchmarks.experiments.kafka_broker import Broker
from benchmarks.experiments.silver_bench import settings_for
from benchmarks.experiments.synthetic import frames

ROOT = Path(__file__).resolve().parents[2]
VARIANTS = {'two': ['pipeline/bronze/kafka_raw_to_bronze.py', 'pipeline/silver/bronze_to_silver.py'],
            'one': ['pipeline/bronze_and_silver.py']}


def tree(pid):
    found = [pid]
    for child in Path(f'/proc/{pid}/task/{pid}/children').read_text().split():
        found += tree(int(child))
    return found


def pss_mb(pids):
    total = 0
    for pid in pids:
        try:
            for process in tree(pid):
                text = Path(f'/proc/{process}/smaps_rollup').read_text()
                total += int(next(line for line in text.splitlines() if line.startswith('Pss:')).split()[1])
        except (FileNotFoundError, ProcessLookupError):
            pass
    return total // 1024


async def produce(bootstrap, topic, rate, seconds):
    from aiokafka import AIOKafkaProducer
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    begin, sent = time.monotonic(), 0
    try:
        for frame in frames(int(rate * seconds)):
            await asyncio.sleep(max(0, begin + sent / rate - time.monotonic()))
            await producer.send(topic, frame['payload_json'].encode(), key=frame['channel_id'].encode())
            sent += 1
    finally:
        await producer.stop()


def check(running, logs):
    if any(p.poll() is not None for processes in running.values() for p in processes):
        raise RuntimeError(f'a pipeline process ended early; see {logs}')


def summary(base, memory):
    from deltalake import DeltaTable
    bronze = DeltaTable(f'{base}/bronze').to_pyarrow_table(columns=['kafka_timestamp', 'ingested_at'])
    silver = DeltaTable(f'{base}/silver/chat_messages').to_pyarrow_table(columns=['kafka_timestamp', 'silver_processed_at'])
    def lag(table, column):
        # Rows of the second half of the run, after both JVMs have warmed up.
        rows = sorted((r['kafka_timestamp'], (r[column] - r['kafka_timestamp']).total_seconds()) for r in table.to_pylist())
        return round(statistics.median(seconds for _, seconds in rows[len(rows) // 2:]), 1) if rows else None
    commits = sorted((p for p in Path(base, 'silver_checkpoint/commits').iterdir() if p.name.isdigit()), key=lambda p: int(p.name))
    ends = [p.stat().st_mtime for p in commits]
    gaps = [b - a for a, b in zip(ends, ends[1:])][len(ends) // 2:]
    late = memory[len(memory) // 2:]
    return {'pss_mb_median': round(statistics.median(late)), 'pss_mb_max': max(late), 'bronze_rows': bronze.num_rows,
            'silver_chat_rows': silver.num_rows, 'bronze_lag_s': lag(bronze, 'ingested_at'),
            'silver_lag_s': lag(silver, 'silver_processed_at'), 'silver_batches': len(ends),
            'silver_batch_interval_s': round(statistics.median(gaps), 1) if gaps else None}


async def experiment(args):
    with tempfile.TemporaryDirectory() as root:
        broker = Broker(args.kafka_home, args.port, root)
        broker.start()
        running, memory = {}, {v: [] for v in VARIANTS}
        try:
            await broker.ready()
            bootstrap, topic = f'127.0.0.1:{args.port}', 'exp.single.jvm'
            feed = asyncio.create_task(produce(bootstrap, topic, args.rate, args.minutes * 60))
            await asyncio.sleep(3)
            cores = {'two': args.cores_two, 'one': args.cores_one}
            for variant, scripts in VARIANTS.items():
                base = f'{root}/{variant}'
                settings_for(base, **{'app.kafka.bootstrap.servers': bootstrap, 'app.kafka.topic': topic})
                running[variant] = []
                for script in scripts:
                    if 'bronze_to_silver' in script:
                        while not Path(base, 'bronze/_delta_log/00000000000000000000.json').exists():
                            check(running, args.logs)
                            await asyncio.sleep(1)
                    log = open(f'{args.logs}/{variant}-{Path(script).stem}.log', 'w')
                    running[variant].append(subprocess.Popen(
                        ['taskset', '-c', cores[variant], sys.executable, script, '--properties-file', f'{base}/bench.properties'],
                        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env={**os.environ, 'PYSPARK_PYTHON': sys.executable}))
            while not feed.done():
                await asyncio.sleep(5)
                check(running, args.logs)
                for variant, processes in running.items():
                    memory[variant].append(pss_mb([p.pid for p in processes]))
            await feed
            await asyncio.sleep(60)
            for variant in VARIANTS:
                print(json.dumps({'variant': variant, 'minutes': args.minutes, 'rate': args.rate,
                                  **summary(f'{root}/{variant}', memory[variant])}), flush=True)
        finally:
            for processes in running.values():
                for process in processes:
                    process.send_signal(signal.SIGTERM)
            for processes in running.values():
                for process in processes:
                    try:
                        process.wait(60)
                    except subprocess.TimeoutExpired:
                        process.kill()
            broker.process.kill()
            broker.process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--kafka-home', required=True)
    parser.add_argument('--port', type=int, default=19192)
    parser.add_argument('--minutes', type=float, default=8)
    parser.add_argument('--rate', type=float, default=5)
    parser.add_argument('--cores-two', default='0,1')
    parser.add_argument('--cores-one', default='2,3')
    parser.add_argument('--logs', default=tempfile.gettempdir())
    asyncio.run(experiment(parser.parse_args()))


if __name__ == '__main__':
    main()
