import asyncio
import json
import logging

import pytest
from websockets.exceptions import ConnectionClosedOK

from collector.metrics import CollectorMetrics, metrics
from collector.runtime import CmdCounter, receive_messages
from observability.logs import ROOT_LOGGER, configure_logging, fields, get_logger
from observability.stage import StageMonitor, offset_span


@pytest.fixture(autouse=True)
def clean():
    metrics.reset()
    yield
    metrics.reset()
    root = logging.getLogger(ROOT_LOGGER)
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    root.propagate = True


def gauge(name, stage):
    return metrics.gauges[name].get((('stage', stage),))


def test_error_log_line_names_time_stage_channel_and_code_location(tmp_path, monkeypatch):
    monkeypatch.setenv('LOG_DIR', str(tmp_path))
    configure_logging('collector')
    try:
        raise ConnectionError('broker down')
    except ConnectionError:
        get_logger('collector').exception('publish failed', extra=fields(channel_id='abc', batch_id=None))

    line = json.loads((tmp_path / 'collector.log').read_text())
    assert line['stage'] == 'collector' and line['level'] == 'ERROR' and line['ts'].endswith('+00:00')
    assert line['channel_id'] == 'abc' and 'batch_id' not in line
    assert line['error_type'] == 'ConnectionError' and line['error'] == 'broker down'
    assert 'test_observability.py' in line['traceback']


def test_unparsable_frame_logs_its_byte_size_but_never_its_text(tmp_path, monkeypatch):
    monkeypatch.setenv('LOG_DIR', str(tmp_path))
    configure_logging('collector')
    frame = '{"cmd": 93101, "msg": "비밀 채팅"'

    class Socket:
        frames = [frame]

        async def recv(self):
            if self.frames:
                return self.frames.pop()
            raise ConnectionClosedOK(None, None)

    asyncio.run(receive_messages(Socket(), 'channel-1', 'streamer', CmdCounter(), {'value': 0.0}, object()))

    text = (tmp_path / 'collector.log').read_text()
    failure = next(line for line in map(json.loads, text.splitlines()) if 'payload_bytes' in line)
    assert '비밀' not in text and failure['channel_id'] == 'channel-1'
    assert failure['payload_bytes'] == len(frame.encode())


def test_unwritable_log_dir_does_not_stop_the_service(tmp_path, monkeypatch):
    blocked = tmp_path / 'file'
    blocked.write_text('')
    monkeypatch.setenv('LOG_DIR', str(blocked))
    configure_logging('collector')
    get_logger('collector').info('still running')


def test_histogram_keeps_no_samples_by_default():
    registry = CollectorMetrics()
    for _ in range(1000):
        registry.observe('chzzk_raw_publish_seconds', 0.3, backend='kafka')
    histogram = registry.histograms['chzzk_raw_publish_seconds'][(('backend', 'kafka'),)]
    assert histogram.samples == [] and histogram.count == 1000
    text = registry.render().decode()
    assert 'chzzk_raw_publish_seconds_bucket{backend="kafka",le="0.1"} 0' in text
    assert 'chzzk_raw_publish_seconds_bucket{backend="kafka",le="0.5"} 1000' in text
    assert 'chzzk_raw_publish_seconds_bucket{backend="kafka",le="+Inf"} 1000' in text


class Query:
    isActive = True

    def __init__(self, *progress, active=False, message='Waiting for next trigger'):
        self.recentProgress = list(progress)
        self.lastProgress = progress[-1] if progress else None
        self.status = {'isTriggerActive': active, 'message': message}


def progress(rows, start, end, batch_id=1):
    return {'batchId': batch_id, 'timestamp': str(batch_id), 'numInputRows': rows,
            'durationMs': {'triggerExecution': 2500},
            'sources': [{'startOffset': start, 'endOffset': end}]}


def test_bronze_counts_offsets_that_never_arrived_once_per_batch():
    monitor = StageMonitor('bronze', '5 seconds')
    query = Query(progress(8, '{"t":{"0":100}}', '{"t":{"0":110}}'), active=True)
    monitor.poll(query)
    monitor.poll(query)
    assert metrics.counter_total('chzzk_bronze_missing_offsets_total') == 2
    assert metrics.counter_total('chzzk_stage_frames_total') == 8
    assert gauge('chzzk_stage_last_duration_seconds', 'bronze') == 2.5
    assert gauge('chzzk_stage_interval_seconds', 'bronze') == 5


def test_missing_offsets_are_summed_over_partitions_and_a_new_partition_is_skipped():
    start, end = {'t': {'0': 100, '1': 40}}, {'t': {'0': 110, '1': 45, '2': 7}}
    assert offset_span({'startOffset': start, 'endOffset': end}) == 15
    StageMonitor('bronze', '5 seconds').poll(Query(progress(12, {'t': {'0': 100, '1': 40}}, {'t': {'0': 110, '1': 45}})))
    assert metrics.counter_total('chzzk_bronze_missing_offsets_total') == 3


def test_batches_finished_between_polls_are_all_counted():
    StageMonitor('bronze', '5 seconds').poll(Query(*(progress(5, {'t': {'0': n}}, {'t': {'0': n + 5}}, n) for n in range(3))))
    assert metrics.counter_total('chzzk_stage_frames_total') == 15


def test_first_batch_without_start_offset_is_not_reported_as_loss():
    StageMonitor('bronze', '5 seconds').poll(Query(progress(8, None, {'t': {'0': 110}})))
    assert metrics.counter_total('chzzk_bronze_missing_offsets_total') == 0


def test_idle_stage_stays_fresh_but_stuck_or_starting_stage_does_not():
    name = 'chzzk_stage_last_success_timestamp_seconds'
    monitor = StageMonitor('silver', '10 seconds')
    monitor.poll(Query(active=True, message='Getting offsets from KafkaV2'))
    monitor.poll(Query(message='Initializing sources'))
    assert gauge(name, 'silver') is None
    monitor.poll(Query())
    assert gauge(name, 'silver') is not None


def test_metrics_failure_never_reaches_the_pipeline():
    class Broken:
        @property
        def lastProgress(self):
            raise RuntimeError('py4j gone')

    StageMonitor('silver', 'garbage').poll(Broken())


def test_port_in_use_only_warns():
    first = StageMonitor('gold', '10 seconds', '127.0.0.1', 0)
    try:
        assert StageMonitor('gold', '10 seconds', '127.0.0.1', first.server.server_address[1]).server is None
    finally:
        first.server.shutdown()
        first.server.server_close()


def test_silver_batch_failure_is_logged_with_its_batch_id(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from pipeline.silver import bronze_to_silver as silver
    monkeypatch.setenv('LOG_DIR', str(tmp_path))
    configure_logging('silver', console_level=logging.WARNING)

    def fail(*_args):
        raise ValueError('bad batch')

    monkeypatch.setattr(silver, 'write_batch', fail)
    with pytest.raises(ValueError):
        silver.process_batch(None, 42, SimpleNamespace(output_path='o', bronze_path='b'))
    line = json.loads((tmp_path / 'silver.log').read_text())
    assert line['batch_id'] == 42 and line['error'] == 'bad batch'
