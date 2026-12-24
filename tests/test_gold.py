"""Gold session inputs, refresh targets, and DuckDB aggregation over small Silver Delta tables."""
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline.gold.silver_to_gold import (EPOCH, changed_sessions, load_settings, micros, overlapping, read_sessions,
                                  replace_conditions, seconds, widen_ranges)

NOW = datetime(2026, 9, 23, 5, 0, tzinfo=timezone.utc)


def control_db(path, sessions, channels=()):
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE monitored_channels (channel_id TEXT PRIMARY KEY, channel_name TEXT)')
    db.execute('CREATE TABLE monitoring_sessions (id INTEGER PRIMARY KEY, channel_id TEXT, channel_name TEXT, '
               'started_at TEXT, ended_at TEXT, stop_reason TEXT)')
    db.executemany('INSERT INTO monitored_channels VALUES (?, ?)', channels)
    db.executemany('INSERT INTO monitoring_sessions VALUES (?, ?, ?, ?, ?, ?)', sessions)
    db.commit()
    db.close()
    return str(path)


def test_sessions_use_start_date_in_kst_and_fill_missing_names(tmp_path):
    path = control_db(tmp_path / 'control.db', [
        (1, 'a', None, '2026-09-22T17:09:55+09:00', '2026-09-23T03:40:51+09:00', 'BROADCAST_ENDED'),
        (2, 'b', 'named', '2026-09-23T00:30:00+09:00', None, None),
    ], [('a', 'from channels')])
    first, ongoing = read_sessions(path, NOW)
    assert first['broadcast_date_kst'] == date(2026, 9, 22)
    assert first['started_at'] == datetime(2026, 9, 22, 8, 9, 55, tzinfo=timezone.utc)
    assert first['channel_name'] == 'from channels'
    assert ongoing['broadcast_date_kst'] == date(2026, 9, 23)
    assert ongoing['ended_at'] is None and ongoing['effective_end'] == NOW


def test_overlapping_sessions_of_one_channel_are_rejected(tmp_path):
    path = control_db(tmp_path / 'control.db', [
        (1, 'a', 'a', '2026-09-22T17:00:00+09:00', '2026-09-22T19:00:00+09:00', None),
        (2, 'a', 'a', '2026-09-22T18:00:00+09:00', '2026-09-22T20:00:00+09:00', None),
    ])
    with pytest.raises(ValueError, match='overlap') as error:
        read_sessions(path, NOW)
    assert 'channel a' in str(error.value) and '--full' in str(error.value)


def test_session_ending_before_it_starts_names_the_row_to_fix(tmp_path):
    path = control_db(tmp_path / 'control.db', [
        (7, 'a', 'a', '2026-09-22T19:00:00+09:00', '2026-09-22T18:59:00+09:00', 'BROADCAST_ENDED'),
    ])
    with pytest.raises(ValueError, match='Session 7 of channel a ends before it starts'):
        read_sessions(path, NOW)


def test_back_to_back_sessions_and_missing_db(tmp_path):
    path = control_db(tmp_path / 'control.db', [
        (1, 'a', 'a', '2026-09-22T17:00:00+09:00', '2026-09-22T19:00:30+09:00', 'SERVER_SHUTDOWN'),
        (2, 'a', 'a', '2026-09-22T19:00:30+09:00', '2026-09-22T20:00:00+09:00', None),
        (3, 'b', 'b', '2026-09-22T18:00:00+09:00', '2026-09-22T20:00:00+09:00', None),
    ])
    assert [s['session_id'] for s in read_sessions(path, NOW)] == [1, 2, 3]
    with pytest.raises(FileNotFoundError):
        read_sessions(str(tmp_path / 'missing.db'), NOW)


def test_rebuild_targets_new_and_changed_sessions_only():
    start, ended = datetime(2026, 9, 22, 17, 0, tzinfo=timezone.utc), datetime(2026, 9, 22, 18, 0, tzinfo=timezone.utc)
    def session(session_id, ended_at, reason='BROADCAST_ENDED', started_at=start, channel='a'):
        return {'session_id': session_id, 'channel_id': channel, 'started_at': started_at, 'ended_at': ended_at,
                'stop_reason': reason, 'channel_name': 'name'}
    sessions = [session(1, ended), session(2, None, None), session(3, ended), session(4, ended),
                session(5, ended, started_at=start + timedelta(minutes=5)), session(6, ended, channel='b')]
    stored = {i: {'record': ('a', micros(start), micros(ended), 'BROADCAST_ENDED', 'name')} for i in (1, 5, 6)}
    stored[2] = {'record': ('a', micros(start), None, None, 'name')}
    stored[4] = {'record': ('a', micros(start), micros(ended), 'SERVER_SHUTDOWN', 'name')}
    # 1 is unchanged and 2 is live with an unchanged record, so neither rereads Silver; 3 is not in Gold yet,
    # 4 has a corrected end reason, 5 a corrected start, 6 a corrected channel.
    assert changed_sessions(sessions, stored) == {3, 4, 5, 6}

    # The Collector reopens a closed session when the same broadcast reconnects: Gold stored an end, the record has
    # none now, so the session is rewritten as live again rather than kept as a finished broadcast.
    assert changed_sessions([session(1, None)], stored) == {1}


def test_rebuilt_sessions_rewrite_every_minute_their_boundaries_moved():
    minute = 60_000_000
    def at(m):
        return EPOCH + timedelta(minutes=m)
    def session(session_id, channel, start, end):
        return {'session_id': session_id, 'channel_id': channel, 'started_at': at(start), 'effective_end': at(end)}
    sessions = [session(1, 'a', 10, 20), session(2, 'b', 100, 130), session(3, 'c', 0, 5)]
    # Session 1 used to reach a 25-minute event; its end moved to 20, so minutes up to 25 become session-less.
    stored = {1: {'events': (10 * minute, 25 * minute)}}
    ranges = widen_ranges({'b': (90 * minute, 95 * minute)}, sessions, {1, 2}, stored)
    assert ranges == {'a': (10 * minute, 25 * minute), 'b': (90 * minute, 129 * minute)}
    # Session 3 moved from channel 'old' to 'c': both channels' rows in its span are rewritten.
    stored[3] = {'record': ('old',), 'events': (minute, 3 * minute)}
    assert widen_ranges({}, sessions, {3}, stored) == {'c': (0, 4 * minute), 'old': (0, 4 * minute)}


def test_replace_conditions_cover_channel_minute_ranges_and_sessions():
    minutes, sessions = replace_conditions({2, 1}, {'abc': (60_000_000, 120_000_000), 'd': (0, 0)})
    assert sessions == 'session_id IN (1, 2)'
    assert minutes == ("(channel_id = 'abc' AND minute_start BETWEEN to_timestamp_micros(60000000) AND to_timestamp_micros(120000000))"
                       " OR (channel_id = 'd' AND minute_start BETWEEN to_timestamp_micros(0) AND to_timestamp_micros(0))")
    # A live session with no new events rewrites its session row only.
    assert replace_conditions({3}, {}) == (None, 'session_id IN (3)')
    assert replace_conditions(set(), {}) == (None, None)
    with pytest.raises(ValueError, match='channel_id'):
        replace_conditions(set(), {"x' OR true --": (0, 0)})


def test_sessions_holding_a_rewritten_minute_are_refreshed():
    minute = 60_000_000
    def session(session_id, channel, start, end):
        return {'session_id': session_id, 'channel_id': channel, 'started_at': EPOCH + timedelta(minutes=start),
                'effective_end': EPOCH + timedelta(minutes=end)}
    # Range 'a' covers minutes 10 and 11. Session 2 ends 30 seconds into minute 10, session 3 starts at minute 12.
    sessions = [session(1, 'a', 0, 9), session(2, 'a', 9, 10.5), session(3, 'a', 12, 20), session(4, 'b', 10, 11)]
    assert overlapping(sessions, {'a': (10 * minute, 11 * minute)}) == {2}
    assert overlapping(sessions, {}) == set()


def test_trigger_intervals_fall_back_per_layer_and_paths_stay_apart(tmp_path):
    assert (seconds('10 seconds'), seconds('1 minute'), seconds(' 5 second ')) == (10, 60, 5)
    with pytest.raises(ValueError, match='interval'):
        seconds('500 milliseconds')
    base = tmp_path / 'data'
    props = tmp_path / 'local.properties'
    props.write_text(f'app.bucket.uri={base}\napp.kafka.bootstrap.servers=localhost:9092\napp.kafka.topic=raw\n'
                     'app.kafka.startingOffsets=earliest\nspark.streaming.trigger.interval=5 seconds\n')
    settings = load_settings(['--properties-file', str(props)])
    assert settings.gold_path == str(base / 'gold')
    assert settings.silver.runtime.processing_time == settings.processing_time == '5 seconds' and not settings.full
    props.write_text(props.read_text() + 'app.silver.trigger.interval=10 seconds\napp.gold.trigger.interval=15 seconds\n')
    settings = load_settings(['--properties-file', str(props), '--full'])
    assert (settings.silver.runtime.processing_time, settings.processing_time, settings.full) == ('10 seconds', '15 seconds', True)
    props.write_text(props.read_text() + f'app.gold.path={base}/silver/gold\n')
    with pytest.raises(ValueError, match='overlap'):
        load_settings(['--properties-file', str(props)])


# Aggregation and refresh over Silver tables holding only the columns Gold reads; the real-data comparison with the
# former Spark Gold is in docs/decisions/2026-11-08-gold-duckdb.md.
MS = datetime(2026, 9, 22, 15, 0, tzinfo=timezone.utc)  # 2026-09-23 00:00 KST
FIRST_SESSIONS = [
    # Session 1 starts mid-minute at 23:59:30 KST on 9/22 and has a 19-minute silence.
    (1, 'channel', 'one', '2026-09-22T23:59:30+09:00', '2026-09-23T00:25:00+09:00', 'BROADCAST_ENDED'),
    # Session 2 is ongoing without data; session 3 on another channel has an event every minute.
    (2, 'channel', 'one', '2026-09-23T00:30:00+09:00', None, None),
    (3, 'other', 'two', '2026-09-23T00:00:00+09:00', '2026-09-23T00:05:30+09:00', 'BROADCAST_ENDED')]
NOW_LIVE = MS + timedelta(hours=1)


def at(seconds):
    return MS + timedelta(seconds=seconds)


def silver(path, chats=(), donations=()):
    """Append events: chats (seconds, user, status[, channel]), donations (seconds, amount, pay_type)."""
    import pyarrow as pa
    from deltalake import write_deltalake
    ts = pa.timestamp('us', tz='UTC')
    chats = [(*c, 'channel')[:4] for c in chats]
    tables = {
        'chat_messages': pa.table({'channel_id': [c[3] for c in chats], 'event_time': pa.array([at(c[0]) for c in chats], ts),
                                   'message_status': [c[2] for c in chats], 'actor_user_id': [c[1] for c in chats]}),
        'donations': pa.table({'channel_id': pa.array(['channel'] * len(donations), pa.string()),
                               'event_time': pa.array([at(d[0]) for d in donations], ts),
                               'is_anonymous': pa.array([True] * len(donations), pa.bool_()),
                               'pay_type': pa.array([d[2] for d in donations], pa.string()),
                               'pay_amount': pa.array([d[1] for d in donations], pa.int64())}),
        'subscription_notifications': pa.table({'channel_id': pa.array([], pa.string()), 'event_time': pa.array([], ts)}),
        'subscription_gifts': pa.table({'channel_id': pa.array([], pa.string()), 'event_time': pa.array([], ts)}),
    }
    for name, rows in tables.items():
        write_deltalake(f'{path}/{name}', rows, mode='append')


def gold_rows(con, path, table, where='true'):
    return con.sql(f"SELECT * FROM delta_scan('{path}/{table}') WHERE {where}").to_arrow_table().to_pylist()


def snapshot(con, path):
    return {t: sorted(map(repr, (sorted(r.items()) for r in gold_rows(con, path, t))))
            for t in ('channel_minute_activity', 'broadcast_sessions')}


def update_sessions(db, sql):
    with sqlite3.connect(db) as con:
        con.execute(sql)


@pytest.fixture
def gold(tmp_path):
    from pipeline.gold.silver_to_gold import connect
    db = control_db(tmp_path / 'control.db', FIRST_SESSIONS)
    silver(tmp_path / 'silver',
           chats=[(-40, 'u0', 'NORMAL'), (-10, 'u1', 'NORMAL'), (5, 'u1', 'CBOTBLIND'), (20, 'u2', 'NORMAL'),
                  (20 * 60, 'u1', 'NORMAL'), *[(k * 60 + 1, 'u9', 'NORMAL', 'other') for k in range(6)]],
           donations=[(30, 1000, 'CURRENCY'), (40, 500, 'COIN')])
    con = connect()
    references = iter(range(100))
    def matches_full():
        from pipeline.gold.silver_to_gold import run
        reference = tmp_path / f'reference-{next(references)}'
        run(con, str(tmp_path / 'silver'), str(reference), db, now=NOW_LIVE)
        return snapshot(con, tmp_path / 'gold') == snapshot(con, reference)
    return SimpleNamespace(con=con, db=db, silver=str(tmp_path / 'silver'), path=str(tmp_path / 'gold'),
                           matches_full=matches_full)


def test_full_run_applies_session_boundaries_metrics_and_data_status(gold):
    from pipeline.gold.silver_to_gold import run
    manifest = run(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)
    assert set(manifest['silver_versions']) == {'chat_messages', 'donations', 'subscription_notifications', 'subscription_gifts'}
    minutes = {(r['channel_id'], r['minute_start'], r['session_id']): r
               for r in gold_rows(gold.con, gold.path, 'channel_minute_activity')}
    outside = minutes[('channel', at(-60), None)]
    assert outside['chat_count'] == 1 and outside['broadcast_date_kst'] is None, 'event before session start was assigned'
    first_minute = minutes[('channel', at(-60), 1)]
    assert first_minute['chat_count'] == 1 and first_minute['broadcast_date_kst'] == date(2026, 9, 22)
    busy = minutes[('channel', MS, 1)]
    assert (busy['chat_count'], busy['blinded_chat_count'], busy['unique_chatters']) == (2, 1, 2)
    assert (busy['donation_count'], busy['anonymous_donation_count'], busy['donation_amount_currency'],
            busy['other_pay_type_donation_count']) == (2, 2, 1000, 1)
    sessions = {r['session_id']: r for r in gold_rows(gold.con, gold.path, 'broadcast_sessions')}
    one, two, three = sessions[1], sessions[2], sessions[3]
    assert (one['chat_count'], one['donation_amount_currency']) == (4, 1000)
    assert (one['first_event_at'], one['last_event_at']) == (at(-10), at(20 * 60))
    # Minutes 23:59 … 00:24 KST; 00:01 … 00:19 hold no event, the same 19 minutes the dashboard shades.
    assert one['data_status'] == 'CHECK_GAP' and one['max_gap_minutes'] == 19
    assert 'unique_chatters' not in one
    assert (one['peak_minute_start'], one['peak_minute_chat_count'], one['active_minutes']) == (MS, 2, 3)
    assert one['broadcast_date_kst'] == date(2026, 9, 22)
    assert two['data_status'] == 'NO_DATA' and two['ended_at'] is None and two['duration_minutes'] == 30
    assert three['data_status'] == 'OK' and three['chat_count'] == 6 and three['max_gap_minutes'] == 0


def test_refresh_rewrites_only_what_changed_and_matches_a_full_recompute(gold):
    from deltalake import DeltaTable
    from pipeline.gold.silver_to_gold import refresh
    step = lambda: refresh(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)
    assert step()['mode'] == 'full'  # no Gold yet
    # Without new Silver files or Collector changes only the live session row is rewritten.
    manifest = step()
    assert (manifest['refreshed_channels'], manifest['refreshed_sessions']) == ([], [2])
    # A late chat for ended session 1, a chat in live session 2, one more in session 3 on another channel,
    # and a chat between sessions 1 and 2.
    silver(gold.silver, chats=[(5 * 60, 'u3', 'NORMAL'), (45 * 60, 'u5', 'NORMAL'), (2 * 60 + 5, 'u8', 'NORMAL', 'other'),
                               (27 * 60, 'u4', 'NORMAL')])
    assert step()['refreshed_channels'] == ['channel', 'other']
    assert gold.matches_full(), 'late, cross-channel and session-less events'
    # Session 2 ends at 00:40 without a new event; its 00:45 chat moves to a session-less row instead of vanishing.
    update_sessions(gold.db, "UPDATE monitoring_sessions SET ended_at='2026-09-23T00:40:00+09:00', "
                             "stop_reason='BROADCAST_ENDED' WHERE id=2")
    step()
    two = gold_rows(gold.con, gold.path, 'broadcast_sessions', 'session_id = 2')[0]
    assert two['ended_at'] is not None and two['duration_minutes'] == 10 and two['data_status'] == 'NO_DATA'
    assert gold.matches_full(), 'a session end that leaves an event outside the session'
    # A session recorded later covers the 00:27 chat that was session-less; it moves, not doubles.
    update_sessions(gold.db, "INSERT INTO monitoring_sessions VALUES (4,'channel','one','2026-09-23T00:26:00+09:00',"
                             "'2026-09-23T00:28:00+09:00','BROADCAST_ENDED')")
    step()
    assert gold_rows(gold.con, gold.path, 'broadcast_sessions', 'session_id = 4')[0]['chat_count'] == 1
    assert gold.matches_full(), 'a new session covering a session-less event'
    # A corrected channel moves session 3 away from channel 'other'; its chats there become session-less.
    update_sessions(gold.db, "UPDATE monitoring_sessions SET channel_id='third' WHERE id=3")
    step()
    assert gold_rows(gold.con, gold.path, 'broadcast_sessions', 'session_id = 3')[0]['data_status'] == 'NO_DATA'
    assert gold.matches_full(), 'a corrected session channel'
    # A Silver business-key conflict deletes a donation of an ended session. The rewritten file's removed copy still
    # names that minute, so the next refresh drops it without --full.
    DeltaTable(f'{gold.silver}/donations').delete("pay_type = 'CURRENCY'")
    step()
    one = gold_rows(gold.con, gold.path, 'broadcast_sessions', 'session_id = 1')[0]
    assert (one['donation_count'], one['donation_amount_currency']) == (1, 0)
    assert gold.matches_full(), 'a deleted Silver row'


def test_refresh_falls_back_to_a_full_run_when_it_cannot_tell_what_changed(gold):
    from deltalake import DeltaTable
    from pipeline.gold.silver_to_gold import refresh, run
    run(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)
    # A full run that died midway removed the manifest first, so a half-old Gold is never refreshed in place.
    (Path(gold.path) / '_gold_manifest.json').unlink()
    assert refresh(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)['mode'] == 'full'
    # Gold stopped longer than the Silver retention: the removed file it would read is gone.
    DeltaTable(f'{gold.silver}/donations').delete("pay_type = 'COIN'")
    DeltaTable(f'{gold.silver}/donations').vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    assert refresh(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)['mode'] == 'full'
    assert gold.matches_full()


def test_compaction_leaves_fewer_files_and_the_same_rows(gold):
    from deltalake import DeltaTable
    from pipeline.gold.silver_to_gold import compact, refresh
    for minute in range(6):
        silver(gold.silver, chats=[(minute * 60 + 30, 'u6', 'NORMAL')])
        refresh(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)
    files = lambda: len(DeltaTable(f'{gold.path}/channel_minute_activity').file_uris())
    rows, before = snapshot(gold.con, gold.path), files()
    compact(gold.path)
    assert files() < before and snapshot(gold.con, gold.path) == rows
    silver(gold.silver, chats=[(90, 'u7', 'NORMAL')])
    refresh(gold.con, gold.silver, gold.path, gold.db, now=NOW_LIVE)
    assert gold.matches_full(), 'a refresh after compaction'
