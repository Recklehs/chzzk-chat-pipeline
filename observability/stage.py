"""Health metrics of one pipeline stage. A failure in here is logged and never stops data processing."""
import json
import re
import time

from collector.metrics import metrics, start_metrics_http_server
from observability.logs import fields, get_logger

PORTS = {'bronze': 9101, 'silver': 9102, 'gold': 9103}
INTERVAL = re.compile(r'\s*(\d+)\s*(second|minute)s?\s*')
log = get_logger('stage')


class StageMonitor:
    def __init__(self, stage, interval, host=None, port=None):
        self.stage = stage
        self.server = None
        self._seen = None
        self._poll_failed = False
        match = INTERVAL.fullmatch(interval or '')
        if match:
            metrics.set_gauge('chzzk_stage_interval_seconds', int(match[1]) * (60 if match[2] == 'minute' else 1), stage=stage)
        if host:
            try:
                self.server = start_metrics_http_server(host, PORTS[stage] if port is None else port)
            except OSError:
                log.warning('metrics endpoint unavailable', exc_info=True, extra=fields(host=host))

    def succeeded(self, duration=None):
        """The stage finished a pass, or found nothing left to do."""
        metrics.set_gauge('chzzk_stage_last_success_timestamp_seconds', time.time(), stage=self.stage)
        if duration is not None:
            metrics.set_gauge('chzzk_stage_last_duration_seconds', duration, stage=self.stage)
            metrics.observe('chzzk_stage_duration_seconds', duration, stage=self.stage)

    def frames(self, count):
        metrics.increment('chzzk_stage_frames_total', amount=count, stage=self.stage)

    def poll(self, query):
        """Read what Spark already measured for the last batch."""
        try:
            latest = query.lastProgress
            if latest and position(latest) != self._seen:
                # A stage catching up can finish several batches between polls; Spark keeps the last 100.
                for progress in query.recentProgress:
                    if self._seen is None or position(progress) > self._seen:
                        self._seen = position(progress)
                        self._record(progress)
            status = query.status
            # A trigger stuck on Kafka stays active, so its timestamp goes stale; an idle query is up to date.
            if query.isActive and not status['isTriggerActive'] and status['message'].startswith('Waiting for'):
                self.succeeded()
            self._poll_failed = False
        except Exception:
            if not self._poll_failed:
                log.warning('stage metrics unavailable', exc_info=True)
            self._poll_failed = True

    def _record(self, progress):
        rows = progress['numInputRows']
        if not rows:
            return
        duration = progress['durationMs'].get('triggerExecution', 0) / 1000
        self.succeeded(duration)
        batch = {'batch_id': progress['batchId'], 'duration_seconds': duration}
        # Silver reads a batch several times, so its numInputRows is inflated; it reports its own frame count.
        # Bronze: every Kafka offset the batch covered must have arrived as a row.
        if self.stage == 'bronze':
            self.frames(rows)
            batch['frames'] = rows
            offsets = sum(offset_span(source) for source in progress['sources'])
            metrics.increment('chzzk_bronze_missing_offsets_total', amount=max(0, offsets - rows))
        log.info('batch completed', extra=fields(**batch))


def position(progress):
    return progress['batchId'], progress['timestamp']


def offset_span(source):
    """Offsets between a Kafka source's start and end; partitions without a start (first batch) are skipped."""
    start, end = (json.loads(value) if isinstance(value, str) else value
                  for value in (source.get('startOffset'), source.get('endOffset')))
    if not isinstance(start, dict) or not isinstance(end, dict):
        return 0
    return sum(last - start[topic][partition]
               for topic, partitions in end.items() for partition, last in partitions.items()
               if partition in start.get(topic, {}))
