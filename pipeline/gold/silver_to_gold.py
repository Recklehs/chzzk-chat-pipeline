"""Silver Delta + Collector sessions -> two Gold Delta tables, computed with DuckDB and written with delta-rs.

Default: every trigger rewrites only the minutes that Silver files added or removed since the last refresh touched,
and rebuilds the sessions holding them from minute rows.
--full: recompute everything from the current Silver snapshot (first build, reconciliation).

Gold shares the settings and paths of the Spark layers in this package, but needs no JVM; see
docs/decisions/2026-11-08-gold-duckdb.md.
"""
import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import re
import signal
import sqlite3
import sys
import threading
import time
from urllib.parse import unquote
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from observability.logs import configure_logging, fields, get_logger
from observability.stage import StageMonitor
from pipeline.config import parse_properties_file

KST = ZoneInfo('Asia/Seoul')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MINUTE_US = 60_000_000
GAP_MINUTES = 10  # ponytail: fixed warning threshold, tune per channel if quiet streams get flagged
SOURCES = ('chat_messages', 'donations', 'subscription_notifications', 'subscription_gifts')
COUNTS = ('chat_count', 'blinded_chat_count', 'donation_count', 'anonymous_donation_count',
          'donation_amount_currency', 'other_pay_type_donation_count',
          'subscription_notification_count', 'subscription_gift_count')
CHANNEL_ID = re.compile(r'[0-9A-Za-z_-]+')


@dataclass(frozen=True)
class GoldSettings:
    silver: object  # spark.bronze_to_silver.SilverSettings
    gold_path: str
    control_db: str
    processing_time: str
    full: bool = False


def load_settings(argv=None):
    from pipeline.silver.bronze_to_silver import load_settings as load_silver_settings
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--properties-file', required=True)
    parser.add_argument('--full', action='store_true', help='Recompute every session from the current Silver snapshot and exit')
    args = parser.parse_args(argv)
    silver = load_silver_settings(['--properties-file', args.properties_file])
    props = parse_properties_file(args.properties_file)
    base = Path(silver.bronze_path).parent
    gold = Path(props.get('app.gold.path', str(base / 'gold'))).expanduser().resolve()
    control_db = Path(props.get('app.control.db.path', 'data/control.db')).expanduser().resolve()
    paths = [Path(p).expanduser().resolve() for p in (silver.bronze_path, silver.runtime.checkpoint_path,
                                                      silver.output_path, silver.checkpoint_path)] + [gold]
    for i, path in enumerate(paths):
        if any(path == other or path in other.parents or other in path.parents for other in paths[i+1:]):
            raise ValueError('Bronze/Silver/Gold paths and checkpoints must not overlap')
    interval = props.get('app.gold.trigger.interval', silver.runtime.processing_time)
    seconds(interval)  # fail fast on an interval the timer cannot follow
    return GoldSettings(silver, str(gold), str(control_db), interval, args.full)


def seconds(interval):
    match = re.fullmatch(r'\s*(\d+)\s*(second|minute)s?\s*', interval)
    if not match:
        raise ValueError(f'Unsupported trigger interval {interval!r}; use "N seconds" or "N minutes"')
    return int(match[1]) * (60 if match[2] == 'minute' else 1)


def micros(value):
    return None if value is None else (value - EPOCH) // timedelta(microseconds=1)


def read_sessions(db_path, now):
    """Collector monitoring sessions as UTC instants; ongoing sessions end at `now`."""
    if not Path(db_path).exists():
        raise FileNotFoundError(f'Collector control DB not found: {db_path}')
    with closing(sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)) as db:
        rows = db.execute(
            'SELECT s.id, s.channel_id, COALESCE(s.channel_name, c.channel_name), s.started_at, s.ended_at, s.stop_reason '
            'FROM monitoring_sessions s LEFT JOIN monitored_channels c ON c.channel_id = s.channel_id '
            'ORDER BY s.channel_id, s.started_at').fetchall()
    sessions = []
    for session_id, channel_id, name, started, ended, reason in rows:
        started_at = datetime.fromisoformat(started).astimezone(timezone.utc)
        ended_at = datetime.fromisoformat(ended).astimezone(timezone.utc) if ended else None
        effective_end = ended_at or now
        # Collector writes both times from one clock and reuses a channel's open session, so these only fire on a
        # hand-edited row or a clock jump. Stop rather than count events twice; README lists the repair steps.
        if effective_end < started_at:
            raise ValueError(f'Session {session_id} of channel {channel_id} ends before it starts '
                             f'({started} -> {ended}); fix monitoring_sessions in {db_path}, then run --full')
        previous = sessions[-1] if sessions else None
        if previous and previous['channel_id'] == channel_id and previous['effective_end'] > started_at:
            raise ValueError(f'Sessions {previous["session_id"]} and {session_id} of channel {channel_id} overlap, '
                             f'so an event would count twice; fix monitoring_sessions in {db_path}, then run --full')
        sessions.append({'session_id': session_id, 'channel_id': channel_id, 'channel_name': name,
                         'started_at': started_at, 'ended_at': ended_at, 'effective_end': effective_end,
                         'stop_reason': reason, 'broadcast_date_kst': started_at.astimezone(KST).date()})
    return sessions


def record(session):
    """The Collector fields a Gold session row was computed from."""
    return (session['channel_id'], micros(session['started_at']), micros(session['ended_at']),
            session['stop_reason'], session['channel_name'])


def changed_sessions(sessions, stored):
    """Sessions whose minutes Gold must rebuild without new events: new, or with a changed Collector record."""
    return {s['session_id'] for s in sessions if stored.get(s['session_id'], {}).get('record') != record(s)}


def widen_ranges(ranges, sessions, rebuilt, stored):
    """Add each rebuilt session's span to the per-channel minute ranges that get rewritten.

    A changed start, end or channel moves events between a session and no session. The span is stretched to
    the session's previously stored first/last event, on both its current and stored channel, so both sides
    are rewritten and every event is counted once.
    """
    for s in sessions:
        if s['session_id'] not in rebuilt:
            continue
        previous = stored.get(s['session_id'], {})
        first, last = previous.get('events', (None, None))
        low = min(v for v in (micros(s['started_at']), first) if v is not None)
        high = max(v for v in (micros(s['effective_end']) - 1, last, low) if v is not None)
        low, high = low - low % MINUTE_US, high - high % MINUTE_US
        for channel in {s['channel_id'], previous.get('record', (s['channel_id'],))[0]}:
            old = ranges.get(channel)
            ranges[channel] = (min(low, old[0]), max(high, old[1])) if old else (low, high)
    return ranges


def overlapping(sessions, ranges):
    """Sessions with a minute inside a rewritten range; their rows are rebuilt from the new minute rows."""
    return {s['session_id'] for s in sessions if s['channel_id'] in ranges
            and micros(s['started_at']) < ranges[s['channel_id']][1] + MINUTE_US
            and micros(s['effective_end']) > ranges[s['channel_id']][0]}


def replace_conditions(session_ids, ranges):
    """delta-rs overwrite predicates (DataFusion SQL) for the rows one incremental refresh rewrites.

    `ranges` maps channel -> (first, last) minute in epoch micros; every row of that channel in the range is rewritten.
    """
    for channel in ranges:
        if not CHANNEL_ID.fullmatch(channel):
            raise ValueError(f'Unexpected channel_id {channel!r}')
    ids = ', '.join(str(int(i)) for i in sorted(session_ids))
    minutes = ' OR '.join(f"(channel_id = '{c}' AND minute_start BETWEEN to_timestamp_micros({int(lo)}) AND to_timestamp_micros({int(hi)}))"
                          for c, (lo, hi) in sorted(ranges.items()))
    return minutes or None, f'session_id IN ({ids})' if ids else None


def changed_files(table_path, after, upto):
    """Data files that commits after..upto added or removed; dataChange=false commits (compaction) only move rows.

    Removed files stay on disk until VACUUM, so a deleted Silver row still names the minute Gold must rewrite.
    """
    files = []
    for version in range(after + 1, upto + 1):
        for line in (Path(table_path) / '_delta_log' / f'{version:020d}.json').read_text().splitlines():
            action = json.loads(line)
            change = action.get('add') or action.get('remove')
            if change and change.get('dataChange', True):
                files.append(str(Path(table_path) / unquote(change['path'])))
    return files


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def connect():
    import duckdb
    con = duckdb.connect()
    con.sql("INSTALL delta; LOAD delta; SET TimeZone = 'UTC'")
    return con


def silver_versions(silver_path):
    from deltalake import DeltaTable
    return {t: DeltaTable(f'{silver_path}/{t}').version() for t in SOURCES}


def session_table(sessions):
    import pyarrow as pa
    ts = pa.timestamp('us', tz='UTC')
    return pa.Table.from_pylist(sessions, schema=pa.schema([
        ('session_id', pa.int64()), ('channel_id', pa.string()), ('channel_name', pa.string()), ('started_at', ts),
        ('ended_at', ts), ('effective_end', ts), ('stop_reason', pa.string()), ('broadcast_date_kst', pa.date32())]))


def minutes_sql(silver_path, windows=None):
    """Silver events -> one row per channel, minute and session. Needs `sessions` and, with windows, `windows`.

    `windows` (low, high) narrows the scan with plain literals Delta can skip files on; the semi-join to `windows`
    then keeps each channel's exact range.
    """
    scope = semi = ''
    if windows:
        scope = (f" WHERE event_time >= {quote(windows[0].isoformat())}::TIMESTAMPTZ"
                 f" AND event_time < {quote(windows[1].isoformat())}::TIMESTAMPTZ")
        semi = (' WHERE EXISTS (SELECT 1 FROM windows w WHERE w.channel_id = ev.channel_id'
                ' AND ev.event_time >= w.w_start AND ev.event_time < w.w_end)')
    scan = lambda table: f'delta_scan({quote(f"{silver_path}/{table}")}){scope}'
    sums = ', '.join(f'sum({c})::BIGINT {c}' for c in COUNTS)
    return f"""
WITH ev AS (
  SELECT channel_id, event_time, 1 chat_count, coalesce((message_status = 'CBOTBLIND')::BIGINT, 0) blinded_chat_count,
         0 donation_count, 0 anonymous_donation_count, 0 donation_amount_currency, 0 other_pay_type_donation_count,
         0 subscription_notification_count, 0 subscription_gift_count, actor_user_id chatter
  FROM {scan('chat_messages')}
  UNION ALL
  SELECT channel_id, event_time, 0, 0, 1, coalesce(is_anonymous::BIGINT, 0),
         coalesce(CASE WHEN pay_type = 'CURRENCY' THEN pay_amount ELSE 0 END, 0),
         coalesce((pay_type <> 'CURRENCY')::BIGINT, 0), 0, 0, NULL
  FROM {scan('donations')}
  UNION ALL SELECT channel_id, event_time, 0, 0, 0, 0, 0, 0, 1, 0, NULL FROM {scan('subscription_notifications')}
  UNION ALL SELECT channel_id, event_time, 0, 0, 0, 0, 0, 0, 0, 1, NULL FROM {scan('subscription_gifts')}
)
SELECT ev.channel_id, date_trunc('minute', ev.event_time) minute_start, s.session_id, s.broadcast_date_kst, {sums},
       count(DISTINCT chatter) unique_chatters, min(ev.event_time) first_event_at, max(ev.event_time) last_event_at
FROM ev LEFT JOIN sessions s
  ON ev.channel_id = s.channel_id AND ev.event_time >= s.started_at AND ev.event_time < s.effective_end
{semi}
GROUP BY ALL
"""


def sessions_sql(minutes):
    """Session rows built from minute rows alone, so a refresh never has to reread a session's Silver events.

    `minutes` is a relation of Gold minute rows; `sessions` holds the sessions to build.
    """
    sums = ', '.join(f'sum({c})::BIGINT {c}' for c in COUNTS)
    zeros = ', '.join(f'coalesce(t.{c}, 0) {c}' for c in COUNTS)
    minute = lambda c: f'epoch_us({c}) // {MINUTE_US}'
    return f"""
WITH spans AS (
  SELECT *, {minute('started_at')} first_minute, {minute("effective_end - INTERVAL 1 MICROSECOND")} last_minute
  FROM sessions),
gaps AS (
  -- Empty minutes before each event minute, counting from the session's first minute for the first one.
  SELECT m.*, {minute('m.minute_start')} - coalesce(lag({minute('m.minute_start')}) OVER (
           PARTITION BY m.session_id ORDER BY m.minute_start), sp.first_minute - 1) - 1 empty_before
  FROM {minutes} m JOIN spans sp USING (session_id)),
totals AS (
  SELECT session_id, {sums}, count(*) active_minutes, min(first_event_at) first_event_at,
         max(last_event_at) last_event_at, max({minute('minute_start')}) last_event_minute,
         max(empty_before) max_inner_gap
  FROM gaps GROUP BY session_id),
peaks AS (
  SELECT session_id, minute_start peak_minute_start, chat_count peak_minute_chat_count FROM {minutes}
  WHERE session_id IS NOT NULL AND chat_count > 0
  QUALIFY row_number() OVER (PARTITION BY session_id ORDER BY chat_count DESC, minute_start) = 1),
joined AS (
  SELECT sp.*, {zeros}, coalesce(t.active_minutes, 0) active_minutes, t.first_event_at, t.last_event_at,
         t.last_event_minute, t.max_inner_gap, p.peak_minute_start, p.peak_minute_chat_count,
         (epoch_us(sp.effective_end) / 1e6 - epoch_us(sp.started_at) / 1e6) / 60 duration_minutes
  FROM spans sp LEFT JOIN totals t USING (session_id) LEFT JOIN peaks p USING (session_id)),
gapped AS (
  -- The longest run of calendar minutes with no event, the same runs the dashboard shades as gaps.
  SELECT *, CASE WHEN duration_minutes > 0 THEN chat_count / duration_minutes END chats_per_minute,
         (CASE WHEN last_event_at IS NULL THEN greatest(last_minute - first_minute + 1, 0)
               ELSE greatest(max_inner_gap, last_minute - last_event_minute) END)::DOUBLE max_gap_minutes
  FROM joined)
SELECT * EXCLUDE (effective_end, first_minute, last_minute, last_event_minute, max_inner_gap),
       CASE WHEN last_event_at IS NULL THEN 'NO_DATA' WHEN max_gap_minutes >= {GAP_MINUTES} THEN 'CHECK_GAP'
            ELSE 'OK' END data_status
FROM gapped
"""


def read_manifest(gold_path):
    try:
        return json.loads((Path(gold_path) / '_gold_manifest.json').read_text())
    except FileNotFoundError:
        return {}


def write_manifest(gold_path, manifest):
    pending = Path(gold_path) / '_gold_manifest.json.tmp'
    pending.write_text(json.dumps(manifest, indent=2) + '\n')
    pending.replace(Path(gold_path) / '_gold_manifest.json')


def run(con, silver_path, gold_path, control_db, now=None):
    """Full recompute. Versions are read first: a Silver commit landing during the read is counted now and its
    minutes are rewritten again by the next refresh, which is harmless because rewrites replace rows."""
    from deltalake import write_deltalake
    now = now or datetime.now(timezone.utc)
    Path(gold_path).mkdir(parents=True, exist_ok=True)
    # Until both tables are rewritten the old manifest would point a refresh at a half-old Gold; without it the
    # next refresh starts over with a full run.
    (Path(gold_path) / '_gold_manifest.json').unlink(missing_ok=True)
    versions = silver_versions(silver_path)
    con.register('sessions', session_table(read_sessions(control_db, now)))
    minutes = con.sql(minutes_sql(silver_path)).to_arrow_table()
    con.register('minutes', minutes)
    outputs = {'channel_minute_activity': minutes, 'broadcast_sessions': con.sql(sessions_sql('minutes')).to_arrow_table()}
    for table, rows in outputs.items():
        write_deltalake(f'{gold_path}/{table}', rows, mode='overwrite', schema_mode='overwrite')
    manifest = {'mode': 'full', 'computed_at': now.isoformat(), 'silver_path': silver_path, 'silver_versions': versions,
                'control_db_path': control_db, 'gap_minutes': GAP_MINUTES}
    write_manifest(gold_path, manifest)
    return manifest


def refresh(con, silver_path, gold_path, control_db, now=None):
    """Rewrite only the minutes that Silver changes or Collector records touched, then the sessions holding them.

    The manifest keeps the Silver version each table was read up to; files committed after it name the new events.
    Session rows come from minute rows, so an ongoing session without new events rereads no Silver at all.
    """
    import duckdb
    from deltalake import write_deltalake
    now = now or datetime.now(timezone.utc)
    minutes_path, sessions_path = f'{gold_path}/channel_minute_activity', f'{gold_path}/broadcast_sessions'
    previous = read_manifest(gold_path).get('silver_versions')
    versions = silver_versions(silver_path)
    # No manifest means a first run, a Gold from before this format or a full run that died midway.
    if not previous or not (Path(sessions_path) / '_delta_log').exists() or any(versions[t] < previous[t] for t in SOURCES):
        return run(con, silver_path, gold_path, control_db, now)
    try:
        files = [f for t in SOURCES for f in changed_files(f'{silver_path}/{t}', previous[t], versions[t])]
        ranges = {} if not files else {channel: (low, high) for channel, low, high in con.sql(
            f"SELECT channel_id, epoch_us(date_trunc('minute', min(event_time))), epoch_us(date_trunc('minute', max(event_time)))"
            f" FROM read_parquet([{', '.join(map(quote, files))}], union_by_name = true) GROUP BY channel_id").fetchall()}
    except (FileNotFoundError, duckdb.IOException):
        # The commit log or a removed file was already cleaned up (Gold stopped longer than the retention).
        return run(con, silver_path, gold_path, control_db, now)
    sessions = read_sessions(control_db, now)
    stored = {sid: {'record': (channel, started, ended, reason, name), 'events': (first, last)}
              for sid, channel, started, ended, reason, name, first, last in con.sql(
                  'SELECT session_id, channel_id, epoch_us(started_at), epoch_us(ended_at), stop_reason, channel_name, '
                  f'epoch_us(first_event_at), epoch_us(last_event_at) FROM delta_scan({quote(sessions_path)})').fetchall()}
    rebuilt = changed_sessions(sessions, stored)
    # ponytail: one range per channel, so a late event rewrites every minute since it; split ranges if late events get common
    ranges = widen_ranges(ranges, sessions, rebuilt, stored)
    # Live sessions get a new duration and trailing gap every trigger even when none of their minutes changed.
    refreshed = rebuilt | overlapping(sessions, ranges) | {s['session_id'] for s in sessions if s['ended_at'] is None}
    minutes_where, sessions_where = replace_conditions(refreshed, ranges)
    con.register('sessions', session_table(sessions))
    if minutes_where:
        import pyarrow as pa
        at = lambda us: EPOCH + timedelta(microseconds=us)
        windows = [{'channel_id': c, 'w_start': at(lo), 'w_end': at(hi + MINUTE_US)} for c, (lo, hi) in ranges.items()]
        ts = pa.timestamp('us', tz='UTC')
        con.register('windows', pa.Table.from_pylist(windows, schema=pa.schema(
            [('channel_id', pa.string()), ('w_start', ts), ('w_end', ts)])))
        span = (min(w['w_start'] for w in windows), max(w['w_end'] for w in windows))
        write_deltalake(minutes_path, con.sql(minutes_sql(silver_path, span)).to_arrow_table(), mode='overwrite',
                        predicate=minutes_where)
    if sessions_where:
        con.register('sessions', session_table([s for s in sessions if s['session_id'] in refreshed]))
        minutes = f"(SELECT * FROM delta_scan({quote(minutes_path)}) WHERE {sessions_where})"
        write_deltalake(sessions_path, con.sql(sessions_sql(minutes)).to_arrow_table(), mode='overwrite',
                        predicate=sessions_where)
    manifest = {'mode': 'stream', 'computed_at': now.isoformat(), 'silver_path': silver_path, 'silver_versions': versions,
                'refreshed_sessions': sorted(refreshed), 'refreshed_channels': sorted(ranges),
                'control_db_path': control_db, 'gap_minutes': GAP_MINUTES}
    write_manifest(gold_path, manifest)
    return manifest


@contextmanager
def gold_lock(settings):
    import fcntl
    path = Path(settings.gold_path)
    path.mkdir(parents=True, exist_ok=True)
    with (path / '.writer.lock').open('a+') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError('Another Gold writer is already using this output') from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def main(argv=None):
    settings = load_settings(argv)
    configure_logging('gold', console_level=logging.WARNING)
    log = get_logger('gold')
    args = (settings.silver.output_path, settings.gold_path, settings.control_db)
    with gold_lock(settings):
        con = connect()
        if settings.full:
            print('[gold] ' + json.dumps(run(con, *args)), flush=True)
            return
        stop = threading.Event()
        previous = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            monitor = StageMonitor('gold', settings.processing_time, settings.silver.runtime.metrics_host)
            print('GOLD_READY', flush=True)
            interval = seconds(settings.processing_time)
            # One loop covers both new Silver rows and ongoing or just-ended sessions that receive none.
            while not stop.is_set():
                started = time.monotonic()
                manifest = refresh(con, *args)
                print('[gold] ' + json.dumps(manifest), flush=True)
                duration = time.monotonic() - started
                monitor.succeeded(duration)
                log.info('refresh completed', extra=fields(duration_seconds=round(duration, 3), mode=manifest.get('mode'),
                                                           silver_versions=manifest.get('silver_versions')))
                stop.wait(max(0.0, interval - (time.monotonic() - started)))
        except Exception:
            log.critical('Gold stopped', exc_info=True)
            raise
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


if __name__ == '__main__':
    main()
