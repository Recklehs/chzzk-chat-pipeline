"""Silver stream timing on synthetic Bronze, through the real settings, session and streaming query.

prepare: python -m benchmarks.experiments.silver_bench prepare --base DIR --frames N
run:     python -m benchmarks.experiments.silver_bench run --base DIR --batches 12 [--frames-per-batch 45] [--out FILE]

`run` works on a copy of DIR, so every variant starts from the same tables. The first batches warm the JVM up and are
reported but left out of the median.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import statistics
import sys
import tempfile
import time

os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
ROOT = Path(__file__).resolve().parents[2]


def settings_for(base, **overrides):
    from pipeline.silver.bronze_to_silver import load_settings
    lines = [line for line in (ROOT / 'pipeline/conf/local.properties').read_text().splitlines()
             if not line.startswith(('app.bucket.uri', *overrides))]
    lines += [f'app.bucket.uri={base}', 'spark.ui.enabled=false', *[f'{k}={v}' for k, v in overrides.items()]]
    path = Path(base) / 'bench.properties'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(lines) + '\n')
    return load_settings(['--properties-file', str(path)])


def session(settings, driver_memory='1g'):
    os.environ['PYSPARK_SUBMIT_ARGS'] = f'--driver-memory {driver_memory} pyspark-shell'
    from pipeline.bronze.kafka_raw_to_bronze import create_spark_session
    spark = create_spark_session(settings.runtime, kafka=False)
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def prepare(base, count):
    from benchmarks.experiments.synthetic import append_bronze
    from pipeline.silver.bronze_to_silver import create_query, writer_lock
    settings = settings_for(base)
    append_bronze(settings.bronze_path, count)
    with writer_lock(settings):
        spark = session(settings, '6g')
        query = create_query(spark, settings)
        query.processAllAvailable()
        query.stop()
        spark.stop()
    (Path(base) / 'frames.txt').write_text(str(count))


def run(base, batches, frames_per_batch, warmup, overrides):
    from benchmarks.experiments.synthetic import append_bronze
    from pipeline.silver.bronze_to_silver import create_query
    offset = int((Path(base) / 'frames.txt').read_text())
    results = []
    with tempfile.TemporaryDirectory(dir=Path(base).parent) as root:
        shutil.copytree(base, root, dirs_exist_ok=True)
        settings = settings_for(root, **{'app.silver.trigger.interval': '0 seconds', **overrides})
        # The checkpoint stores the Bronze table id, not its path, so the copied stream continues where `base` stopped.
        spark = session(settings)
        query = create_query(spark, settings)
        try:
            for _ in range(batches):
                append_bronze(settings.bronze_path, frames_per_batch, offset)
                offset += frames_per_batch
                started = time.perf_counter()
                query.processAllAvailable()
                results.append(round(time.perf_counter() - started, 3))
        finally:
            query.stop()
            spark.stop()
    kept = sorted(results[warmup:])
    return {'seconds': results, 'median': statistics.median(kept), 'max': kept[-1]}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=('prepare', 'run'))
    parser.add_argument('--base', required=True)
    parser.add_argument('--frames', type=int, default=250000)
    parser.add_argument('--batches', type=int, default=12)
    parser.add_argument('--frames-per-batch', type=int, default=45)
    parser.add_argument('--warmup', type=int, default=4)
    parser.add_argument('--conf', action='append', default=[], help='extra key=value for the properties file')
    parser.add_argument('--out')
    args = parser.parse_args()
    if args.command == 'prepare':
        return prepare(args.base, args.frames)
    result = run(args.base, args.batches, args.frames_per_batch, args.warmup, dict(c.split('=', 1) for c in args.conf))
    print(json.dumps(result))
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(result) + '\n')


if __name__ == '__main__':
    main()
