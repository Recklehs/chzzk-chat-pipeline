import importlib
import json

from collector.event_bus import normalize_event_bus_backend
from collector.metrics import metrics

AIOKafkaProducer = None


def load_aiokafka_producer():
    global AIOKafkaProducer
    if AIOKafkaProducer is not None:
        return AIOKafkaProducer

    try:
        module = importlib.import_module("aiokafka")
    except ImportError:  # pragma: no cover - optional dependency until installed
        return None

    AIOKafkaProducer = module.AIOKafkaProducer
    return AIOKafkaProducer


def encode_publish_payload(payload: dict, raw_payload: bytes | str | None = None) -> bytes:
    if raw_payload is None:
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if isinstance(raw_payload, bytes):
        return raw_payload
    if isinstance(raw_payload, str):
        return raw_payload.encode("utf-8")
    raise TypeError("raw_payload must be bytes, str, or None")


class KafkaRawPublisher:
    """Publish inbound raw CHZZK payloads to Kafka."""

    metrics_backend = "kafka"

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        client_id: str = "chzzk-collector",
        *,
        linger_ms: int = 0,
        max_batch_size: int = 16384,
        compression_type: str | None = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.client_id = client_id
        self.linger_ms = linger_ms
        self.max_batch_size = max_batch_size
        self.compression_type = compression_type
        self._producer = None

    async def start(self):
        if self._producer is not None:
            return
        producer_cls = load_aiokafka_producer()
        if producer_cls is None:
            raise RuntimeError("aiokafka is required to enable Kafka publishing.")

        self._producer = producer_cls(
            bootstrap_servers=self.bootstrap_servers,
            client_id=self.client_id,
            linger_ms=self.linger_ms,
            max_batch_size=self.max_batch_size,
            compression_type=self.compression_type,
        )
        await self._producer.start()

    async def stop(self):
        if self._producer is None:
            return
        await self._producer.stop()
        self._producer = None

    async def publish(self, channel_id: str, payload: dict, raw_payload: bytes | str | None = None):
        if self._producer is None:
            raise RuntimeError("KafkaRawPublisher has not been started.")

        data = encode_publish_payload(payload, raw_payload)
        metrics.increment("chzzk_kafka_payload_bytes_total", amount=len(data))

        await self._producer.send_and_wait(
            self.topic,
            key=channel_id.encode("utf-8"),
            value=data,
        )


def build_default_raw_publisher(settings):
    normalize_event_bus_backend(getattr(settings, "event_bus_backend", None))

    return KafkaRawPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic,
        client_id=settings.kafka_client_id,
        linger_ms=settings.kafka_producer_linger_ms,
        max_batch_size=settings.kafka_producer_max_batch_size,
        compression_type=settings.kafka_producer_compression_type,
    )
