"""The shared driver must not move Bronze's event_date partitions to Silver's UTC."""
from unittest.mock import MagicMock

import pytest

from pipeline.bronze.kafka_raw_to_bronze import RuntimeSettings
from pipeline.bronze_and_silver import bronze_session


@pytest.mark.parametrize('properties, zone', [({}, 'Asia/Seoul'), ({'spark.sql.session.timeZone': 'America/New_York'}, 'America/New_York')])
def test_bronze_keeps_its_own_time_zone_on_the_shared_driver(properties, zone):
    spark = MagicMock()
    spark._jvm.java.util.TimeZone.getDefault().getID.return_value = 'Asia/Seoul'
    session = bronze_session(spark, RuntimeSettings(spark_properties=properties))
    assert session is spark.newSession.return_value
    session.conf.set.assert_called_once_with('spark.sql.session.timeZone', zone)
    spark.conf.set.assert_not_called()
