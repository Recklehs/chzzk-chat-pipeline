"""One JSON object per log line, so Loki can answer when, which stage, which channel or batch, and where in the code."""
from datetime import datetime, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path

ROOT_LOGGER = 'chzzk'
MAX_TRACEBACK = 20_000  # a Spark failure can carry a whole query plan; Loki rejects very long lines


class JsonFormatter(logging.Formatter):
    def __init__(self, stage):
        super().__init__()
        self.stage = stage

    def format(self, record):
        entry = {'ts': datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec='milliseconds'),
                 'level': record.levelname, 'stage': self.stage, 'message': record.getMessage(),
                 **getattr(record, 'fields', {})}
        if record.exc_info and record.exc_info[1] is not None:
            text = self.formatException(record.exc_info)
            entry['error_type'] = type(record.exc_info[1]).__name__
            entry['error'] = str(record.exc_info[1])[:2_000]
            # The head shows where we called from, the tail the cause.
            entry['traceback'] = text if len(text) <= MAX_TRACEBACK else (
                text[:MAX_TRACEBACK // 2] + '\n...\n' + text[-MAX_TRACEBACK // 2:])
        return json.dumps(entry, ensure_ascii=False, default=str)


class ConsoleFormatter(logging.Formatter):
    def format(self, record):
        fields = ''.join(f' {key}={value}' for key, value in getattr(record, 'fields', {}).items())
        error = f': {record.exc_info[1]}' if record.exc_info and record.exc_info[1] is not None else ''
        return f'[{record.levelname}] {record.getMessage()}{fields}{error}'


def configure_logging(stage, console_level=logging.INFO):
    """Log to the console, and as JSON to LOG_DIR/<stage>.log when LOG_DIR is set.

    The file, not a network push, is the source for Loki: lines written just before a crash survive in it.
    """
    root = logging.getLogger(ROOT_LOGGER)
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    root.setLevel(logging.INFO)
    root.propagate = False
    console = logging.StreamHandler()
    console.setLevel(console_level)
    console.setFormatter(ConsoleFormatter())
    root.addHandler(console)
    directory = os.environ.get('LOG_DIR', '').strip()
    if directory:
        try:
            Path(directory).mkdir(parents=True, exist_ok=True)
            handler = RotatingFileHandler(Path(directory) / f'{stage}.log', maxBytes=20 * 1024 * 1024, backupCount=5,
                                          encoding='utf-8')
        except OSError:
            root.warning('log file unavailable, logging to the console only', exc_info=True)
        else:
            handler.setFormatter(JsonFormatter(stage))
            root.addHandler(handler)
    return root


def get_logger(name):
    return logging.getLogger(f'{ROOT_LOGGER}.{name}')


def fields(**values):
    """`log.info('message', extra=fields(channel_id=...))`: keys become top-level JSON keys."""
    return {'fields': {key: value for key, value in values.items() if value is not None}}
