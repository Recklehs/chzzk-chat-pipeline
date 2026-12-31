"""Silver table names, keys, schemas and Delta helpers shared by the stream and the Python reference."""
PARSER_VERSION = 'silver-v3.2'
SOURCE_KEY = ('topic', 'partition', 'offset', 'body_index')
TABLES = ('chat_messages', 'donations', 'subscription_gifts',
          'subscription_notifications', 'unclassified_events')
BUSINESS_KEYS = {
    'donations': ('channel_id', 'donation_id'),
    'subscription_gifts': ('channel_id', 'gift_type', 'gift_id', 'recipient_user_id'),
}
CRITICAL = {
    'donations': ('msg_time_ms', 'actor_user_id', 'is_anonymous', 'donation_type', 'pay_type', 'pay_amount', 'message', 'message_status'),
    'subscription_gifts': ('msg_time_ms', 'actor_user_id', 'gift_type', 'gift_id', 'recipient_user_id', 'gift_tier_no', 'message', 'message_status'),
}


def schemas():
    from pyspark.sql.types import (ArrayType, BooleanType, DateType, IntegerType, LongType,
                                  StringType, StructField, StructType, TimestampType)
    s, i, l, t = StringType(), IntegerType(), LongType(), TimestampType()
    coordinate = [StructField(k, typ, False) for k, typ in zip(SOURCE_KEY, (s, i, l, i))]
    common = coordinate + [StructField(k, typ, False) for k, typ in (
        ('channel_id', s), ('source_cmd', i), ('cmd', i), ('message_type_code', i),
        ('msg_time_ms', l), ('event_time', t), ('event_date_kst', DateType()),
        ('kafka_timestamp', t), ('bronze_ingested_at', t), ('silver_processed_at', t),
        ('quality_flags', ArrayType(s, False)))]
    common += [StructField(k, typ, True) for k, typ in (
        ('chat_channel_id', s), ('message_status', s), ('actor_user_id', s), ('nickname', s),
        ('actor_user_role', s), ('message', s), ('sender_subscription_months', i), ('sender_subscription_tier', i))]
    extra = {
        'chat_messages': [],
        'donations': [('donation_id', s, False), ('donation_type', s, False), ('pay_type', s, False),
                      ('pay_amount', l, False), ('is_anonymous', BooleanType(), False)],
        'subscription_gifts': [('gift_id', s, False), ('gift_type', s, False), ('recipient_user_id', s, False), ('gift_tier_no', i, True)],
        'subscription_notifications': [('subscription_months', i, False), ('subscription_tier_no', i, True), ('subscription_tier_name', s, True)],
        'unclassified_events': [('classification_reason', s, False), ('observed_donation_type', s, True), ('observed_gift_type', s, True)],
    }
    result = {name: StructType([StructField.fromJson(f.jsonValue()) for f in common] + [StructField(*f) for f in fields]) for name, fields in extra.items()}
    result['chat_messages']['message'].nullable = False
    result['quarantine'] = StructType(coordinate + [StructField(k, typ, optional) for k, typ, optional in (
        ('channel_id', s, True), ('source_cmd', i, True), ('event_type', s, True),
        ('error_codes', ArrayType(s, False), False), ('error_fields', ArrayType(s, False), False),
        ('parser_version', s, False), ('detected_at', t, False), ('conflict_keys', ArrayType(s, False), False),
        ('related_sources', ArrayType(StructType(coordinate), False), False))])
    return result


def initialize_tables(spark, output_path):
    from delta.tables import DeltaTable
    for table, schema in schemas().items():
        path = f'{output_path}/{table}'
        if not DeltaTable.isDeltaTable(spark, path):
            spark.createDataFrame([], schema).write.format('delta').mode('errorifexists').save(path)
        else:
            actual = spark.read.format('delta').load(path).schema
            # Delta reads relax array/struct nullability; compare names and types, not that read metadata.
            if actual.simpleString() != schema.simpleString():
                raise ValueError(f'Silver schema changed: {table}; use a new output and checkpoint')


def match_expression(fields):
    return ' AND '.join(f't.`{k}` = s.`{k}`' for k in fields)


def merge_quarantine_frame(spark, output_path, df):
    from delta.tables import DeltaTable
    updates = {k: f'array_sort(array_distinct(concat(t.{k}, s.{k})))'
               for k in ('error_codes', 'error_fields', 'conflict_keys', 'related_sources')}
    updates['detected_at'] = 'least(t.detected_at, s.detected_at)'
    (DeltaTable.forPath(spark, f'{output_path}/quarantine').alias('t')
     .merge(df.alias('s'), match_expression((*SOURCE_KEY, 'parser_version')))
     .whenMatchedUpdate(set=updates).whenNotMatchedInsertAll().execute())


def validate_bronze_source(batch, bronze_path=None):
    """Check immutable Kafka content, including sources discarded by business dedup."""
    if batch.isEmpty():
        return
    from pyspark.sql import functions as F
    coordinates = list(SOURCE_KEY[:3])
    source = batch
    if bronze_path is not None:
        # Bronze is appended in offset order, so the range lets Delta file stats skip unrelated history.
        # A recreated topic restarts offsets inside old files' ranges, and those files are still read.
        low, high = batch.agg(F.min('offset'), F.max('offset')).first()
        source = (batch.sparkSession.read.format('delta').load(bronze_path)
                  .filter(F.col('offset').between(low, high))
                  .join(batch.select(*coordinates).distinct(), coordinates, 'left_semi'))
    timestamp = 'kafka_timestamp' if 'kafka_timestamp' in source.columns else 'kafka_timestamp_ms'
    # DISTINCT includes NULL and omits ingested_at: replay may change ingestion time, never Kafka content.
    conflicts = (source.select(*coordinates, 'payload_json', 'channel_id', timestamp).distinct()
                 .groupBy(*coordinates).count().filter(F.col('count') > 1).limit(1).collect())
    if conflicts:
        location = tuple(conflicts[0][k] for k in coordinates)
        raise ValueError(f'Bronze source content conflict at {location}; repair the source before retrying')
