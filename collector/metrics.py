import time
from bisect import bisect_left
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread

CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"


SECONDS_BUCKETS = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 15, 30, 60)
BUCKETS = {"chzzk_batch_items_per_frame": (1, 2, 5, 10, 20, 50, 100, 500)}


class _Histogram:
    """Count per bucket, so memory does not grow with the number of observations."""

    def __init__(self, name: str):
        self.bounds = BUCKETS.get(name, SECONDS_BUCKETS)
        self.bucket_counts = [0] * len(self.bounds)
        self.count = 0
        self.sum = 0.0
        self.samples: list[float] = []

    def observe(self, value: float, keep_sample: bool) -> None:
        self.count += 1
        self.sum += value
        index = bisect_left(self.bounds, value)
        if index < len(self.bounds):
            self.bucket_counts[index] += 1
        if keep_sample:
            self.samples.append(value)


class CollectorMetrics:
    """Small Prometheus text exporter for collector and benchmark metrics."""

    def __init__(self):
        self.counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(lambda: defaultdict(float))
        self.gauges: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self.histograms: dict[str, dict[tuple[tuple[str, str], ...], _Histogram]] = defaultdict(dict)
        # Benchmarks turn this on for exact quantiles; a long-running service must not keep every value.
        self.keep_samples = False
        self._lock = Lock()

    @staticmethod
    def labels(**labels: object) -> tuple[tuple[str, str], ...]:
        return tuple(sorted((key, str(value)) for key, value in labels.items() if value is not None))

    def increment(self, name: str, amount: float = 1.0, **labels: object) -> None:
        with self._lock:
            self.counters[name][self.labels(**labels)] += amount

    def set_gauge(self, name: str, value: float, **labels: object) -> None:
        with self._lock:
            self.gauges[name][self.labels(**labels)] = value

    def observe(self, name: str, value: float, **labels: object) -> None:
        with self._lock:
            histogram = self.histograms[name].setdefault(self.labels(**labels), _Histogram(name))
            histogram.observe(value, self.keep_samples)

    def time(self, name: str, **labels: object):
        return _MetricTimer(self, name, labels)

    def reset(self) -> None:
        with self._lock:
            self.counters.clear()
            self.gauges.clear()
            self.histograms.clear()

    def snapshot(self) -> dict[str, dict[str, list[dict[str, object]]]]:
        """Counters and histograms; quantiles are exact only with keep_samples, otherwise 0."""
        with self._lock:
            return {
                "counters": {
                    name: [{"labels": dict(labels), "value": value} for labels, value in sorted(values.items())]
                    for name, values in sorted(self.counters.items())
                },
                "histograms": {
                    name: [
                        {
                            "labels": dict(labels),
                            "count": histogram.count,
                            "sum": histogram.sum,
                            "p50": _quantile(histogram.samples, 0.50),
                            "p95": _quantile(histogram.samples, 0.95),
                        }
                        for labels, histogram in sorted(grouped.items())
                    ]
                    for name, grouped in sorted(self.histograms.items())
                },
            }

    def counter_total(self, name: str) -> float:
        with self._lock:
            return sum(self.counters.get(name, {}).values())

    def histogram_p95(self, name: str) -> float:
        with self._lock:
            values = [value for histogram in self.histograms.get(name, {}).values() for value in histogram.samples]
        return _quantile(values, 0.95)

    def render(self) -> bytes:
        lines = []
        with self._lock:
            for kind, families in (("counter", self.counters), ("gauge", self.gauges)):
                for name, values in sorted(families.items()):
                    lines.append(f"# TYPE {name} {kind}")
                    for labels, value in sorted(values.items()):
                        lines.append(f"{name}{_format_labels(labels)} {_format_number(value)}")

            for name, grouped in sorted(self.histograms.items()):
                lines.append(f"# TYPE {name} histogram")
                for labels, histogram in sorted(grouped.items()):
                    total = 0
                    for bound, count in zip(histogram.bounds, histogram.bucket_counts):
                        total += count
                        lines.append(f"{name}_bucket{_format_labels((*labels, ('le', str(bound))))} {total}")
                    lines.append(f"{name}_bucket{_format_labels((*labels, ('le', '+Inf')))} {histogram.count}")
                    lines.append(f"{name}_count{_format_labels(labels)} {histogram.count}")
                    lines.append(f"{name}_sum{_format_labels(labels)} {_format_number(histogram.sum)}")
        return ("\n".join(lines) + "\n").encode("utf-8")


class _MetricTimer:
    def __init__(self, metrics: CollectorMetrics, name: str, labels: dict[str, object]):
        self.metrics = metrics
        self.name = name
        self.labels = labels
        self.started_at = 0.0

    def __enter__(self):
        self.started_at = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.metrics.observe(self.name, time.perf_counter() - self.started_at, **self.labels)
        return False


def _format_labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    encoded = ",".join(f'{key}="{_escape_label(value)}"' for key, value in labels)
    return "{" + encoded + "}"


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: float) -> str:
    if float(value).is_integer():
        return str(int(value))
    return f"{value:.9f}".rstrip("0").rstrip(".")


def _quantile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * q
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    if low == high:
        return float(ordered[low])
    return float(ordered[low] + (ordered[high] - ordered[low]) * (position - low))


metrics = CollectorMetrics()


class MetricsRequestHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split("?", 1)[0] != "/metrics":
            self.send_response(404)
            self.end_headers()
            return

        payload = metrics.render()
        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPE_LATEST)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):  # noqa: A002
        return


def start_metrics_http_server(host: str = "0.0.0.0", port: int = 8000) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), MetricsRequestHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server
