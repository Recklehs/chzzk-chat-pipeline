EVENT_BUS_BACKEND_KAFKA = "kafka"


def normalize_event_bus_backend(value: str | None) -> str:
    normalized = (value or "").strip().lower() or EVENT_BUS_BACKEND_KAFKA
    if normalized != EVENT_BUS_BACKEND_KAFKA:
        raise ValueError(
            f"Unsupported EVENT_BUS_BACKEND '{value}'. Expected: {EVENT_BUS_BACKEND_KAFKA}"
        )
    return normalized
