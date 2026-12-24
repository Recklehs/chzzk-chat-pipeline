"""A single real Kafka broker for one experiment, in KRaft mode under a scratch directory."""
import asyncio
import os
from pathlib import Path
import subprocess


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
