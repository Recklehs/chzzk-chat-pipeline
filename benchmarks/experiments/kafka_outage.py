"""How many chat frames does a Kafka outage cost? A real broker, the real connect_to_chzzk loop, a fake chat server.

python -m benchmarks.experiments.kafka_outage --kafka-home DIR --mode kill|freeze --outage 90 [--port 19092]

The fake server numbers frames per channel by wall-clock time, like a live broadcast: frames sent while the collector
is disconnected are gone. Every variant runs in its own process against the same broker, so one outage hits them all.
Lost = numbers the server produced that never reached the topic. Duplicate = extra copies of a number in the topic.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

VARIANTS = {
    'main': {},
    'timeout+idempotence': {'request_timeout_ms': 600000, 'enable_idempotence': True},
    # Not a candidate: shows that the client's own keepalive is what drops the connection in the variant above.
    'timeout+idempotence+no-keepalive': {'request_timeout_ms': 600000, 'enable_idempotence': True},
    'buffer': {'buffer_max_bytes': 64 * 1024 * 1024},
    'buffer+idempotence': {'buffer_max_bytes': 64 * 1024 * 1024, 'enable_idempotence': True},
}
CHANNELS = [f'channel-{i}' for i in range(4)]
RATE = 5  # frames per second and channel; the local 2026-10-21 run averaged 4.5 over all channels


async def collector(variant, topic, bootstrap, seconds, out):
    """One variant: fake server, four channels through connect_to_chzzk, then a drain period."""
    import websockets
    from collector import runtime
    from collector.control import CmdCounter
    from collector.publisher import KafkaRawPublisher

    begin = time.monotonic()
    first = {}  # the first number each channel was sent; connecting takes a moment at startup
    connections = {c: 0 for c in CHANNELS}
    filler = 'x' * 1500

    async def serve(ws):
        channel = json.loads(await ws.recv())['cid']
        connections[channel] += 1
        await ws.send(json.dumps({'cmd': 10100, 'retCode': 0}))
        number = int((time.monotonic() - begin) * RATE)
        first.setdefault(channel, number)
        while (due := begin + number / RATE) < begin + seconds:
            await asyncio.sleep(max(0, due - time.monotonic()))
            await ws.send(json.dumps({'cmd': 93101, 'bdy': [{'msg': filler, 'n': number}]}))
            number += 1
        await asyncio.sleep(3600)

    class Status:
        timeout_seconds = 1

        async def fetch(self, channel_id):
            return type('Snapshot', (), {'chat_channel_id': channel_id})()

    async def token(cid, timeout_seconds):
        return 'token'

    # No server keepalive: how CHZZK treats a slow reader is unknown, so only the collector's own client can give up here.
    server = await websockets.serve(serve, '127.0.0.1', 0, ping_interval=None)
    port = server.sockets[0].getsockname()[1]
    real_connect = websockets.connect
    keepalive = {'ping_interval': None} if variant.endswith('no-keepalive') else {}
    runtime.websockets.connect = lambda url, **kw: real_connect(f'ws://127.0.0.1:{port}', **keepalive, **kw)
    runtime.get_access_token = token
    publisher = KafkaRawPublisher(bootstrap, topic, compression_type='lz4', **VARIANTS[variant])
    await publisher.start()
    tasks = [asyncio.create_task(runtime.connect_to_chzzk(c, c, CmdCounter(), Status(), publisher)) for c in CHANNELS]
    peak = 0
    while time.monotonic() < begin + seconds + 15:
        await asyncio.sleep(0.2)
        peak = max(peak, publisher._buffered_bytes)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.wait_for(publisher.stop(), 30)
    Path(out).write_text(json.dumps({'generated': seconds * RATE * len(CHANNELS) - sum(first.values()),
                                     'reconnects': sum(connections.values()) - len(CHANNELS), 'peak_buffer_bytes': peak}))


async def read_topic(topic, bootstrap):
    from aiokafka import AIOKafkaConsumer
    consumer = AIOKafkaConsumer(topic, bootstrap_servers=bootstrap, auto_offset_reset='earliest', enable_auto_commit=False)
    await consumer.start()
    seen, order = {}, {}
    try:
        while batch := await consumer.getmany(timeout_ms=3000):
            for messages in batch.values():
                for m in messages:
                    number = json.loads(m.value)['bdy'][0]['n']
                    key = (m.key.decode(), number)
                    seen[key] = seen.get(key, 0) + 1
                    order.setdefault(key[0], []).append(number)
    finally:
        await consumer.stop()
    return seen, all(numbers == sorted(numbers) for numbers in order.values())


class Broker:
    def __init__(self, home, port, root):
        self.home, self.port, self.root = Path(home), port, Path(root)
        config = (f'process.roles=broker,controller\nnode.id=1\ncontroller.quorum.voters=1@127.0.0.1:{port + 1}\n'
                  f'listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{port + 1}\n'
                  f'advertised.listeners=PLAINTEXT://127.0.0.1:{port}\ncontroller.listener.names=CONTROLLER\n'
                  'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT\n'
                  'offsets.topic.replication.factor=1\ntransaction.state.log.replication.factor=1\n'
                  f'transaction.state.log.min.isr=1\nlog.dirs={root}/logs\n')
        (self.root / 'server.properties').write_text(config)
        self.env = {**os.environ, 'KAFKA_HEAP_OPTS': '-Xmx512m', 'LOG_DIR': f'{root}/applogs'}
        subprocess.run([self.home / 'bin/kafka-storage.sh', 'format', '-t', '5L6g3nShT-eMCtK--X86sw', '-c',
                        self.root / 'server.properties'], env=self.env, check=True, capture_output=True)

    def start(self):
        self.process = subprocess.Popen([self.home / 'bin/kafka-server-start.sh', self.root / 'server.properties'],
                                        env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    async def ready(self):
        while True:
            try:
                _, writer = await asyncio.open_connection('127.0.0.1', self.port)
                writer.close()
                return
            except OSError:
                await asyncio.sleep(0.2)


async def experiment(args):
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    bootstrap = f'127.0.0.1:{args.port}'
    root = tempfile.mkdtemp(prefix='kafka-outage-')
    broker = Broker(args.kafka_home, args.port, root)
    broker.start()
    try:
        await broker.ready()
        topics = {v: f'exp.{v.replace("+", ".")}' for v in VARIANTS}
        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
        await admin.start()
        await admin.create_topics([NewTopic(t, 1, 1) for t in topics.values()])
        await admin.close()
        seconds = args.before + args.outage + args.after
        children = {v: subprocess.Popen([sys.executable, '-m', __spec__.name, '--variant', v, '--topic', t, '--bootstrap', bootstrap,
                                         '--seconds', str(seconds), '--out', f'{root}/{v}.json'],
                                        stdout=open(f'{root}/{v}.log', 'w'), stderr=subprocess.STDOUT) for v, t in topics.items()}
        await asyncio.sleep(args.before)
        if args.outage and args.mode == 'kill':
            broker.process.kill()
            broker.process.wait()
            await asyncio.sleep(args.outage)
            broker.start()
        elif args.outage:
            broker.process.send_signal(signal.SIGSTOP)
            await asyncio.sleep(args.outage)
            broker.process.send_signal(signal.SIGCONT)
        await asyncio.sleep(args.after)
        for child in children.values():
            await asyncio.to_thread(child.wait, 90)
        for v, t in topics.items():
            stats = json.loads(Path(f'{root}/{v}.json').read_text())
            seen, ordered = await read_topic(t, bootstrap)
            print(json.dumps({'variant': v, 'mode': args.mode, 'outage_s': args.outage, **stats, 'lost': stats['generated'] - len(seen),
                              'duplicates': sum(seen.values()) - len(seen), 'in_order': ordered}), flush=True)
    finally:
        broker.process.kill()
        broker.process.wait()
        if args.keep_logs:
            print(f'logs: {root}', file=sys.stderr)
        else:
            shutil.rmtree(root)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--kafka-home')
    parser.add_argument('--port', type=int, default=19092)
    parser.add_argument('--mode', choices=('kill', 'freeze'), default='kill')
    parser.add_argument('--before', type=int, default=15)
    parser.add_argument('--outage', type=int, default=90)
    parser.add_argument('--after', type=int, default=45)
    parser.add_argument('--keep-logs', action='store_true')
    for name in ('--variant', '--topic', '--bootstrap', '--out'):
        parser.add_argument(name, help=argparse.SUPPRESS)
    parser.add_argument('--seconds', type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.variant:
        asyncio.run(collector(args.variant, args.topic, args.bootstrap, args.seconds, args.out))
    else:
        asyncio.run(experiment(args))


if __name__ == '__main__':
    main()
