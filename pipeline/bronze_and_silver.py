"""Bronze and Silver streaming queries in one Spark driver, so one JVM is paid for instead of two.

python pipeline/bronze_and_silver.py --properties-file pipeline/conf/local.properties

Paths, checkpoints and trigger intervals are those of the two separate jobs, so either way of running can take over from
the other. Do not run this next to them. Either query failing ends the process; Kafka and the checkpoints hold the rest.
"""
from pathlib import Path
import signal
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.bronze.kafka_raw_to_bronze import create_spark_session, create_streaming_query, load_runtime_settings
from pipeline.silver.bronze_to_silver import create_query, load_settings, writer_lock


def bronze_session(spark, settings):
    """A session with its own SQL settings on the shared driver.

    Silver needs a UTC session, while Bronze's `event_date` partition follows the machine's time zone unless configured.
    """
    session = spark.newSession()
    local = spark._jvm.java.util.TimeZone.getDefault().getID()
    session.conf.set('spark.sql.session.timeZone', settings.spark_properties.get('spark.sql.session.timeZone', local))
    return session


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    silver = load_settings(argv)
    bronze = load_runtime_settings(argv)
    stopped = False

    def request_stop(_signum, _frame):
        nonlocal stopped
        stopped = True

    with writer_lock(silver):
        spark = create_spark_session(silver.runtime, kafka=True)
        queries = []
        previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            queries.append(create_streaming_query(bronze_session(spark, bronze), bronze))
            print('SPARK_BRONZE_READY', flush=True)
            # Silver reads the Bronze table, which a first run creates with its first batch.
            from delta.tables import DeltaTable
            while not stopped and not DeltaTable.isDeltaTable(spark, silver.bronze_path):
                queries[0].awaitTermination(1)
            if not stopped:
                queries.append(create_query(spark, silver))
                print('SPARK_SILVER_READY', flush=True)
            while not stopped and not any(query.awaitTermination(1) for query in queries):
                pass
        finally:
            for query in reversed(queries):
                query.stop()
            spark.stop()
            for sig, handler in previous.items():
                signal.signal(sig, handler)


if __name__ == '__main__':
    main()
