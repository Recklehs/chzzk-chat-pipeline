from pyspark.sql import functions as F


def transform_raw_messages(raw_kafka_df):
    """Keep one original frame per row; event-specific parsing belongs in Silver."""
    frames = raw_kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("channel_id"),
        F.col("value").cast("string").alias("payload_json"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date("timestamp").alias("event_date"),
    ).withColumn("cmd", F.get_json_object("payload_json", "$.cmd").try_cast("int"))
    # Old Kafka records can still contain connection acknowledgements.
    return frames.filter(F.col("cmd").isNull() | (F.col("cmd") != 10100))
