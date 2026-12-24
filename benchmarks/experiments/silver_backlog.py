"""Can Silver catch up on a Bronze backlog with the default 1 GB driver heap?

python -m benchmarks.experiments.silver_backlog --bronze DIR/bronze [--limit 64m] [--driver-memory 1g] [--timeout 900]

Reads an existing synthetic Bronze (see silver_bench prepare) with a fresh Silver and checkpoint, `--available-now` style.
Prints the batches, the time, GC time, the highest heap use seen at 0.5 s samples, and how the run ended.
"""
import argparse
import json
from pathlib import Path
import tempfile
import threading
import time

from benchmarks.experiments.silver_bench import session, settings_for


def main():
    from dataclasses import replace
    from pipeline.silver.bronze_to_silver import create_query
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--bronze', required=True)
    parser.add_argument('--limit')
    parser.add_argument('--driver-memory', default='1g')
    parser.add_argument('--timeout', type=int, default=900)
    args = parser.parse_args()
    bronze = Path(args.bronze).resolve()
    result = {'frames_dir': bronze.parent.name, 'limit': args.limit, 'driver_memory': args.driver_memory}
    with tempfile.TemporaryDirectory(dir=bronze.parent.parent) as root:
        settings = settings_for(root, **{'app.silver.maxBytesPerTrigger': args.limit or ''})  # empty: no limit
        settings = replace(settings, bronze_path=str(bronze), available_now=True)
        spark = session(settings, args.driver_memory)
        beans = spark._jvm.java.lang.management.ManagementFactory.getMemoryMXBean()
        collectors = spark._jvm.java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()
        peak, stop = [0], threading.Event()

        def sample():
            while not stop.wait(0.5):
                peak[0] = max(peak[0], beans.getHeapMemoryUsage().getUsed())
        threading.Thread(target=sample, daemon=True).start()
        started = time.time()
        query = create_query(spark, settings)
        try:
            finished = query.awaitTermination(args.timeout)
            result['outcome'] = 'completed' if finished else 'timeout'
        except Exception as exc:
            text = str(exc)
            result['outcome'] = 'OutOfMemoryError' if 'OutOfMemory' in text or 'heap space' in text else text[:300]
        result['seconds'] = round(time.time() - started)
        try:
            progress = [p for p in query.recentProgress if p['numInputRows']]
            result.update(batches=len(progress), largest_batch_rows=max((p['numInputRows'] for p in progress), default=0),
                          gc_seconds=round(sum(c.getCollectionTime() for c in collectors) / 1000),
                          peak_heap_mb=peak[0] >> 20)
            if result['outcome'] == 'completed':
                result['chat_rows'] = spark.read.format('delta').load(f'{settings.output_path}/chat_messages').count()
        except Exception as exc:  # the JVM may be gone after an OutOfMemoryError
            result['after'] = type(exc).__name__
        stop.set()
        print(json.dumps(result), flush=True)
        try:
            query.stop()
            spark.stop()
        except Exception:
            pass


if __name__ == '__main__':
    main()
