import asyncio

from collector import publisher as module


class FlakyProducer:
    """Fails while `down`, then takes everything; `reject` names values the broker refuses for good."""

    def __init__(self, **kwargs):
        self.kwargs, self.down, self.reject, self.sent = kwargs, False, set(), []

    async def start(self): ...

    async def stop(self): ...

    async def send_and_wait(self, topic, *, key, value):
        await asyncio.sleep(0)
        if value in self.reject:
            raise MessageSizeTooLargeError(value)
        if self.down:
            raise ConnectionError('broker down')
        self.sent.append((key, value))


class MessageSizeTooLargeError(Exception): ...


async def started(monkeypatch, **options):
    monkeypatch.setattr(module, 'AIOKafkaProducer', FlakyProducer)
    real_sleep = asyncio.sleep
    monkeypatch.setattr(module.asyncio, 'sleep', lambda seconds: real_sleep(0))  # skip the retry pause
    publisher = module.KafkaRawPublisher('localhost:9092', 'raw', **options)
    await publisher.start()
    return publisher, publisher._producer


def test_buffer_accepts_frames_during_an_outage_and_sends_them_in_order(monkeypatch):
    async def scenario():
        publisher, producer = await started(monkeypatch, buffer_max_bytes=1000)
        producer.down = True
        for i in range(5):
            await asyncio.wait_for(publisher.publish('c', {}, raw_payload=str(i)), 1)
        assert producer.sent == [] and publisher._buffered_bytes == 5
        producer.down = False
        await publisher.stop()
        assert producer.sent == [(b'c', str(i).encode()) for i in range(5)]
        assert publisher._buffered_bytes == 0
    asyncio.run(scenario())


def test_full_buffer_blocks_publish_until_the_broker_returns(monkeypatch):
    async def scenario():
        publisher, producer = await started(monkeypatch, buffer_max_bytes=3)
        producer.down = True
        await publisher.publish('c', {}, raw_payload='aaa')
        blocked = asyncio.create_task(publisher.publish('c', {}, raw_payload='bbb'))
        done, _ = await asyncio.wait([blocked], timeout=0.05)
        assert not done
        producer.down = False
        await asyncio.wait_for(blocked, 1)
        await publisher.stop()
        assert [value for _, value in producer.sent] == [b'aaa', b'bbb']
    asyncio.run(scenario())


def test_permanently_rejected_frame_does_not_hold_back_the_channel(monkeypatch):
    async def scenario():
        publisher, producer = await started(monkeypatch, buffer_max_bytes=1000)
        producer.reject = {b'huge'}
        for value in ('huge', 'next'):
            await publisher.publish('c', {}, raw_payload=value)
        await publisher.stop()
        assert producer.sent == [(b'c', b'next')]
    asyncio.run(scenario())


def test_default_still_waits_for_the_broker(monkeypatch):
    async def scenario():
        publisher, producer = await started(monkeypatch)
        producer.down = True
        try:
            await publisher.publish('c', {}, raw_payload='a')
        except ConnectionError:
            return
        raise AssertionError('publish() returned before the broker took the frame')
    asyncio.run(scenario())
