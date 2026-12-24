"""Synthetic Bronze frames for experiments: CHZZK-shaped JSON with no real users or messages.

Defaults follow the local 2026-10-21 run (858 Silver batches): about 45 frames per 10 seconds, 1.9 events per frame,
8 channels. Text is random Hangul, so compression ratios and absolute speeds do not carry over to real chat.
"""
from datetime import datetime, timezone
import json
from pathlib import Path
import random

START_MS = 1790089200000  # 2026-09-23 00:00 KST, the timestamp tests/test_silver.py uses
CHANNELS = [f'{i:032x}' for i in range(1, 9)]
FRAMES_PER_SECOND = 4.5


def hangul(rng, low, high):
    return ''.join(chr(rng.randint(0xAC00, 0xD7A3)) if rng.random() > 0.15 else ' ' for _ in range(rng.randint(low, high)))


def event(rng, serial, at_ms, channel):
    """One chat (97%), donation, gift or subscription item; ids derive from `serial`, so none collide by accident."""
    user = f'{rng.randint(1, 20000):032x}'
    profile = {'userIdHash': user, 'nickname': hangul(rng, 2, 8), 'profileImageUrl': '', 'userRoleCode': 'common_user',
               'badge': None, 'title': None, 'verifiedMark': False, 'activityBadges': [],
               'streamingProperty': {'subscription': {'accumulativeMonth': rng.randint(1, 30), 'tier': 1,
                                                      'badge': {'imageUrl': f'https://example.invalid/badge/{rng.randint(1, 40)}.png'}}}}
    extras = {'chatType': 'STREAMING', 'osType': rng.choice(['PC', 'AOS', 'IOS']), 'emojis': {},
              'streamingChannelId': channel, 'extraToken': f'{rng.getrandbits(256):064x}'}
    item = {'svcid': 'game', 'cid': channel[:6], 'mbrCnt': rng.randint(100, 9000), 'uid': user, 'msg': hangul(rng, 2, 40),
            'msgTypeCode': 1, 'msgStatusType': 'NORMAL', 'ctime': at_ms, 'utime': at_ms, 'msgTime': at_ms}
    pick = rng.random()
    if pick < 0.97:
        cmd = 93101
    else:
        cmd = 93102
        if pick < 0.99:
            item['msgTypeCode'] = 10
            extras.update(donationType='CHAT', donationId=f'donation-{serial}', payType='CURRENCY',
                          payAmount=rng.choice([1000, 5000, 10000]), isAnonymous=False)
        elif pick < 0.995:
            item['msgTypeCode'] = 11
            extras.update(month=rng.randint(1, 30), tierNo=1, tierName='fan')
        else:
            item['msgTypeCode'] = 12
            extras.update(giftType='SUBSCRIPTION_GIFT_RECEIVER', giftId=f'gift-{serial}', receiverUserIdHash=user, giftTierNo=1)
    # CHZZK sends both as JSON text inside the JSON frame.
    item['profile'], item['extras'] = json.dumps(profile, ensure_ascii=False), json.dumps(extras, ensure_ascii=False)
    return cmd, item


def frames(count, start_offset=0, start_ms=START_MS, frames_per_second=FRAMES_PER_SECOND):
    """Yield Bronze rows for offsets start_offset.. ; the same offset always yields the same content."""
    for offset in range(start_offset, start_offset + count):
        rng = random.Random(offset)
        at_ms = start_ms + int(offset * 1000 / frames_per_second)
        channel = rng.choice(CHANNELS)
        cmd, first = event(rng, offset * 10, at_ms, channel)
        body = [first]
        for i in range(1, rng.choice([1, 1, 2, 2, 3])):
            other_cmd, item = event(rng, offset * 10 + i, at_ms, channel)
            if other_cmd == cmd:
                body.append(item)
        at = datetime.fromtimestamp(at_ms / 1000, timezone.utc)
        yield {'topic': 'chzzk.events.raw', 'partition': 0, 'offset': offset, 'kafka_timestamp': at, 'channel_id': channel,
               'payload_json': json.dumps({'svcid': 'game', 'ver': '1', 'cmd': cmd, 'tid': None, 'cid': channel[:6], 'bdy': body},
                                          ensure_ascii=False, separators=(',', ':')),
               'ingested_at': at, 'event_date': at.date(), 'cmd': cmd}


def arrow_table(rows):
    import pyarrow as pa
    ts = pa.timestamp('us', tz='UTC')
    return pa.Table.from_pylist(list(rows), schema=pa.schema([
        ('topic', pa.string()), ('partition', pa.int32()), ('offset', pa.int64()), ('kafka_timestamp', ts),
        ('channel_id', pa.string()), ('payload_json', pa.string()), ('ingested_at', ts), ('event_date', pa.date32()),
        ('cmd', pa.int32())]))


def append_bronze(path, count, start_offset=0, file_frames=20000, **options):
    """Append `count` frames as Delta commits of at most `file_frames` frames, the way compacted Bronze looks."""
    from deltalake import write_deltalake
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    for at in range(start_offset, start_offset + count, file_frames):
        size = min(file_frames, start_offset + count - at)
        write_deltalake(str(path), arrow_table(frames(size, at, **options)), mode='append', partition_by=['event_date'])
