"""Local Bronze Delta -> six Silver Delta tables, with one checkpoint and writer."""
import argparse
from contextlib import contextmanager
from dataclasses import dataclass, replace
import json
from pathlib import Path
import signal
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.config import parse_properties_file
from pipeline.bronze.kafka_raw_to_bronze import RuntimeSettings, create_spark_session, load_runtime_settings
from pipeline.silver.parser import PARSER_VERSION
from pipeline.silver import native, store

# At or below this many frames the reference implementation writes the batch. A normal 10-second batch has about 45.
SMALL_BATCH_FRAMES = 2000


@dataclass(frozen=True)
class SilverSettings:
    bronze_path: str
    output_path: str
    checkpoint_path: str
    runtime: RuntimeSettings
    available_now: bool = False


def load_settings(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--properties-file', required=True)
    parser.add_argument('--available-now', action='store_true', help='Process the current Bronze snapshot and exit')
    args = parser.parse_args(argv)
    runtime = load_runtime_settings(['--properties-file', args.properties_file])
    props = parse_properties_file(args.properties_file)
    if '://' in runtime.output_path:
        raise ValueError('Silver writer currently supports local filesystem paths')
    bronze = Path(runtime.output_path).expanduser().resolve()
    output = props.get('app.silver.path', str(bronze.parent / 'silver'))
    checkpoint = props.get('app.silver.checkpoint.path', str(bronze.parent / 'silver_checkpoint'))
    if any('://' in path for path in (output, checkpoint)):
        raise ValueError('Silver writer currently supports local filesystem paths')
    output, checkpoint = (Path(path).expanduser().resolve() for path in (output, checkpoint))
    paths = [bronze, output, checkpoint, Path(runtime.checkpoint_path).expanduser().resolve()]
    for i, path in enumerate(paths):
        if any(path == other or path in other.parents or other in path.parents for other in paths[i+1:]):
            raise ValueError('Bronze/Silver/checkpoint paths must not overlap')
    properties = {**runtime.spark_properties, 'spark.sql.session.timeZone': 'UTC'}
    properties.setdefault('spark.sql.shuffle.partitions', '4')
    properties.setdefault('spark.databricks.delta.snapshotPartitions', '4')
    runtime = replace(runtime, spark_app_name='chzzk-bronze-to-silver', spark_properties=properties,
                      processing_time=props.get('app.silver.trigger.interval', runtime.processing_time))
    return SilverSettings(str(bronze), str(output), str(checkpoint), runtime, args.available_now)


@contextmanager
def writer_lock(settings):
    # Local POSIX writer; a distributed deployment needs a distributed writer lease.
    import fcntl
    output = Path(settings.output_path)
    output.mkdir(parents=True, exist_ok=True)
    with (output / '.writer.lock').open('a+') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError('Another Silver writer is already using this output') from exc
        contract = {'parser_version': PARSER_VERSION, 'bronze_path': settings.bronze_path,
                    'checkpoint_path': settings.checkpoint_path}
        path = output / '_silver_contract.json'
        if path.exists():
            if json.loads(path.read_text()) != contract:
                raise ValueError('Silver contract changed; use a new output and checkpoint')
        else:
            checkpoint = Path(settings.checkpoint_path)
            if any(output.glob('*/_delta_log')) or (checkpoint.exists() and any(checkpoint.iterdir())):
                raise ValueError('Missing Silver contract for existing output/checkpoint; use fresh paths')
            pending = output / '_silver_contract.json.tmp'
            pending.write_text(json.dumps(contract, indent=2) + '\n')
            pending.replace(path)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def write_batch(batch, batch_id, output_path, bronze_path):
    """Small batches in Python, backlogs in Spark expressions; tests/check_silver_native.py keeps the two identical.

    native.py pays seconds of planning and code generation per batch whatever its size, and store.py collects the
    batch to the driver, so each is used where its cost does not matter.
    """
    if len(batch.select('offset').take(SMALL_BATCH_FRAMES + 1)) > SMALL_BATCH_FRAMES:
        return native.write_batch(batch, batch_id, output_path, bronze_path)
    try:
        return store.write_batch(batch, batch_id, output_path, bronze_path)
    except UnicodeEncodeError as exc:
        # An unpaired surrogate (\\ud800) passes json.loads but cannot be stored; VARIANT replaces it. Silver writes are
        # idempotent, so running the whole batch again is safe.
        print(f'[spark-silver] batch {batch_id}: {exc!r}, retrying with Spark expressions', flush=True)
        return native.write_batch(batch, batch_id, output_path, bronze_path)


def create_query(spark, settings):
    frames = spark.readStream.format('delta').load(settings.bronze_path)
    writer = (frames.writeStream.option('checkpointLocation', settings.checkpoint_path)
              .foreachBatch(lambda batch, batch_id: write_batch(batch, batch_id, settings.output_path, settings.bronze_path)))
    writer = writer.trigger(availableNow=True) if settings.available_now else writer.trigger(processingTime=settings.runtime.processing_time)
    return writer.start()


def main(argv=None):
    settings = load_settings(argv)
    stopped = False
    def request_stop(_signum, _frame):
        nonlocal stopped
        stopped = True
    with writer_lock(settings):
        spark = create_spark_session(settings.runtime, kafka=False)
        query = None
        previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            query = create_query(spark, settings)
            print('SPARK_SILVER_READY', flush=True)
            while not stopped and not query.awaitTermination(1):
                pass
        finally:
            try:
                if query is not None:
                    query.stop()
            finally:
                spark.stop()
                for sig, handler in previous.items():
                    signal.signal(sig, handler)


if __name__ == '__main__':
    main()
