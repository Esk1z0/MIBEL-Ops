"""JSON log lines on stdout, collected by ``docker logs`` (same shape as the ingestor's).

One JSON object per line: ``time``, ``level``, ``logger``, ``message`` and any field passed with
``extra=``. Message payloads are never logged, only where they are (topic, partition, offset) and why
something happened; passwords never reach a log (AGENTS.md §3).

References: A-32 in docs/06_technical_decisions.md.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from typing import Any


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# attributes every LogRecord has; anything else came through extra= and is written as a field
STANDARD_ATTRIBUTES = set(vars(logging.makeLogRecord({}))) | {"message", "asctime"}
# librdkafka and psycopg are chatty at INFO; their warnings are enough
QUIET_LOGGERS = ("confluent_kafka", "psycopg")


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


class JsonFormatter(logging.Formatter):
    """Format a log record as one compact JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        """Return the record as JSON, with its ``extra`` fields and the exception text if any."""
        document: dict[str, Any] = {
            "time": time.strftime(TIME_FORMAT, time.gmtime(record.created)),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for name, value in vars(record).items():
            if name not in STANDARD_ATTRIBUTES:
                document[name] = value
        if record.exc_info:
            document["exception"] = self.formatException(record.exc_info)
        return json.dumps(document, default=str, ensure_ascii=False)


def configure_logging(level: int = logging.INFO) -> None:
    """Send every log record to stdout as JSON, replacing any handler already installed."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
