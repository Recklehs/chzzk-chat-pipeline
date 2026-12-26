import importlib
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def load_config_module():
    sys.modules.pop("collector.config", None)
    return importlib.import_module("collector.config")


def load_publisher_module():
    sys.modules.pop("collector.publisher", None)
    return importlib.import_module("collector.publisher")


def test_load_settings_defaults_to_kafka(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.delenv("API_KEY", raising=False)
    monkeypatch.delenv("EVENT_BUS_BACKEND", raising=False)

    settings = module.load_settings_from_env()

    assert settings.event_bus_backend == "kafka"
    assert settings.metrics_enabled is False


def test_default_settings_build_kafka_publisher_without_cloud_configuration():
    from collector.control import AppSettings
    from collector.event_bus import normalize_event_bus_backend
    from collector.publisher import KafkaRawPublisher, build_default_raw_publisher

    assert isinstance(build_default_raw_publisher(AppSettings()), KafkaRawPublisher)
    for value in (None, "", "  "):
        assert normalize_event_bus_backend(value) == "kafka"


def test_load_settings_enables_metrics_from_env(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.setenv("EVENT_BUS_BACKEND", "kafka")
    monkeypatch.setenv("METRICS_ENABLED", "true")

    settings = module.load_settings_from_env()

    assert settings.metrics_enabled is True


def test_load_settings_reads_kafka_producer_batching_options(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.setenv("EVENT_BUS_BACKEND", "kafka")
    monkeypatch.setenv("KAFKA_PRODUCER_LINGER_MS", "20")
    monkeypatch.setenv("KAFKA_PRODUCER_MAX_BATCH_SIZE", "65536")

    settings = module.load_settings_from_env()

    assert settings.kafka_producer_linger_ms == 20
    assert settings.kafka_producer_max_batch_size == 65536


def test_load_settings_reads_live_poll_max_interval(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.setenv("CHZZK_LIVE_POLL_SECONDS", "15")
    monkeypatch.setenv("CHZZK_LIVE_POLL_MAX_SECONDS", "60")

    settings = module.load_settings_from_env()

    assert settings.chzzk_live_poll_seconds == 15
    assert settings.chzzk_live_poll_max_seconds == 60


def test_load_settings_reads_kafka_producer_compression_option(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.setenv("EVENT_BUS_BACKEND", "kafka")
    monkeypatch.setenv("KAFKA_PRODUCER_COMPRESSION_TYPE", "lz4")

    settings = module.load_settings_from_env()

    assert settings.kafka_producer_compression_type == "lz4"


def test_load_settings_rejects_invalid_event_bus_backend(monkeypatch):
    module = load_config_module()
    monkeypatch.setattr(module, "load_runtime_env", lambda: None)
    monkeypatch.setenv("EVENT_BUS_BACKEND", "invalid")

    with pytest.raises(ValueError, match="Unsupported EVENT_BUS_BACKEND"):
        module.load_settings_from_env()


def test_build_default_raw_publisher_passes_kafka_batching_options():
    control_module = importlib.import_module("collector.control")
    publisher_module = load_publisher_module()
    settings = control_module.AppSettings(
        event_bus_backend="kafka",
        kafka_bootstrap_servers="localhost:9092",
        kafka_topic="chzzk.events.raw",
        kafka_client_id="chzzk-collector",
        kafka_producer_linger_ms=20,
        kafka_producer_max_batch_size=65536,
        kafka_producer_compression_type="lz4",
    )

    publisher = publisher_module.build_default_raw_publisher(settings)

    assert publisher.linger_ms == 20
    assert publisher.max_batch_size == 65536
    assert publisher.compression_type == "lz4"
