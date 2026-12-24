"""Does a Gold refresh slow down as refreshes pile up? Replays the 10-second loop on synthetic Silver, without waiting.

python -m benchmarks.experiments.gold_growth --refreshes 3000 [--compact-every 360] [--channels 8]

Each step appends one small Silver commit, moves the clock 10 seconds and runs the real refresh(). Silver is compacted
every 50 steps with a dataChange=false commit, as Spark's auto compaction does, so growth comes from Gold itself.
Every --report steps it prints medians over the last steps, Gold's file counts, and the dashboard's /api/sessions time.
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sqlite3
import statistics
import tempfile
import time

import pyarrow as pa

START = datetime(2026, 9, 23, 0, 0, tzinfo=timezone.utc)
TS = pa.timestamp('us', tz='UTC')
BASE = [('channel_id', pa.string()), ('event_time', TS)]
SCHEMAS = {
    'chat_messages': pa.schema([*BASE, ('message_status', pa.string()), ('actor_user_id', pa.string())]),
    'donations': pa.schema([*BASE, ('is_anonymous', pa.bool_()), ('pay_type', pa.string()), ('pay_amount', pa.int64())]),
    'subscription_notifications': pa.schema(BASE),
    'subscription_gifts': pa.schema(BASE),
}


def control_db(path, channels):
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE monitored_channels (channel_id TEXT PRIMARY KEY, channel_name TEXT)')
    db.execute('CREATE TABLE monitoring_sessions (id INTEGER PRIMARY KEY, channel_id TEXT, channel_name TEXT, '
               'started_at TEXT, ended_at TEXT, stop_reason TEXT)')
    db.executemany('INSERT INTO monitoring_sessions VALUES (?, ?, ?, ?, NULL, NULL)',
                   [(i + 1, c, c, START.isoformat()) for i, c in enumerate(channels)])
    db.commit()
    db.close()


def main():
    from deltalake import DeltaTable, write_deltalake
    from fastapi.testclient import TestClient
    from dashboard.app import create_app
    from pipeline.gold import silver_to_gold as gold
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--refreshes', type=int, default=3000)
    parser.add_argument('--compact-every', type=int, default=0)
    parser.add_argument('--channels', type=int, default=8)
    parser.add_argument('--report', type=int, default=500)
    args = parser.parse_args()
    channels = [f'channel-{i}' for i in range(args.channels)]
    rng = random.Random(1)
    with tempfile.TemporaryDirectory() as root:
        silver, gold_path, db = f'{root}/silver', f'{root}/gold', f'{root}/control.db'
        control_db(db, channels)
        for table, schema in SCHEMAS.items():
            write_deltalake(f'{silver}/{table}', schema.empty_table())
        con = gold.connect()
        client = TestClient(create_app(gold_path=gold_path))
        spent, compactions = [], []
        now = START
        for step in range(1, args.refreshes + 1):
            rows = [{'channel_id': rng.choice(channels), 'event_time': now + timedelta(seconds=rng.random() * 10),
                     'message_status': 'NORMAL', 'actor_user_id': f'u{rng.randint(1, 5000)}'} for _ in range(80)]
            write_deltalake(f'{silver}/chat_messages', pa.Table.from_pylist(rows, schema=SCHEMAS['chat_messages']), mode='append')
            if step % 50 == 0:
                DeltaTable(f'{silver}/chat_messages').optimize.compact()
            now += timedelta(seconds=10)
            started = time.perf_counter()
            gold.refresh(con, silver, gold_path, db, now)
            spent.append(time.perf_counter() - started)
            if args.compact_every and step % args.compact_every == 0:
                started = time.perf_counter()
                gold.compact(gold_path)
                compactions.append(time.perf_counter() - started)
            if step % args.report == 0:
                reads = []
                for _ in range(3):
                    # A refresh between reads defeats the version-keyed cache, as every trigger does in production.
                    gold.refresh(con, silver, gold_path, db, now)
                    started = time.perf_counter()
                    assert client.get('/api/sessions').status_code == 200
                    reads.append(time.perf_counter() - started)
                files = {t: len(DeltaTable(f'{gold_path}/{t}').file_uris()) for t in ('channel_minute_activity', 'broadcast_sessions')}
                print(json.dumps({'refreshes': step, 'refresh_ms': round(1000 * statistics.median(spent[-200:])),
                                  'refresh_p95_ms': round(1000 * statistics.quantiles(spent[-200:], n=20)[-1]), 'dashboard_ms': round(1000 * statistics.median(reads)),
                                  'active_files': files, 'log_entries': len(list(Path(gold_path, 'channel_minute_activity/_delta_log').iterdir())),
                                  'files_on_disk': len(list(Path(gold_path, 'channel_minute_activity').glob('*.parquet'))),
                                  'compact_ms': round(1000 * statistics.median(compactions)) if compactions else None}), flush=True)


if __name__ == '__main__':
    main()
