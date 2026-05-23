"""
Logger implementation for Python SDK.
"""
import json
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

from .types import AccessLog as AccessLogType
from .types import ExtAPILog as ExtAPILogType
from .types import Level, SQLLog as SQLLogType, Type
from .context import get_session_id

MAX_MESSAGE_LEN = 65536


def _get_host() -> str:
    """Detect host name."""
    host = os.environ.get("HOSTNAME")
    if host:
        return host
    try:
        host = os.environ.get("HOST")
        if host:
            return host
    except Exception:
        pass
    hostname = os.environ.get("COMPUTERNAME", "")
    if hostname:
        return hostname
    return uuid.uuid4().hex[:8]


def _truncate_message(msg: str) -> str:
    """Truncate message to MAX_MESSAGE_LEN."""
    if len(msg) <= MAX_MESSAGE_LEN:
        return msg
    return msg[:MAX_MESSAGE_LEN - 15] + "...(truncated)"


def _get_timestamp() -> tuple:
    """Return (unix_ms, log_time) tuple."""
    now = datetime.now(timezone.utc)
    unix_ms = int(now.timestamp() * 1000)
    log_time = now.strftime("%Y-%m-%dT%H:%M:%S.%f") + now.strftime("%z")
    if log_time[-6:-5] != "+" and log_time[-6:-5] != "-":
        # Python doesn't add : in timezone by default
        log_time = log_time[:-5] + ":" + log_time[-5:]
    return unix_ms, log_time


class Logger:
    """Main logger class."""

    def __init__(self, output_dir: str, types: List[Type]):
        self._output_dir = output_dir
        self._files: Dict[Type, Optional[object]] = {}
        self._lock = threading.Lock()
        self._host = _get_host()

        os.makedirs(output_dir, exist_ok=True)

        for t in types:
            filepath = os.path.join(output_dir, t.filename())
            self._files[t] = open(filepath, "a", encoding="utf-8")

    def _write_entry(self, log_type: Type, entry: dict):
        """Write a log entry to the appropriate file."""
        with self._lock:
            f = self._files.get(log_type, self._files.get(Type.ROOT))
            if f is None:
                return
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
            f.flush()

    def _log(self, log_type: Type, message: str, level: Level):
        """Internal log method."""
        session_id = get_session_id()
        unix_ms, log_time = _get_timestamp()

        entry = {
            "timestamp": unix_ms,
            "log_time": log_time,
            "level": level.value,
            "type": log_type.value,
            "host": self._host,
            "message": _truncate_message(message),
            "session_id": session_id,
        }

        self._write_entry(log_type, entry)

    def info(self, ctx, log_type: Type, msg: str) -> None:
        self._log(log_type, msg, Level.INFO)

    def debug(self, ctx, log_type: Type, msg: str) -> None:
        self._log(log_type, msg, Level.DEBUG)

    def warn(self, ctx, log_type: Type, msg: str) -> None:
        self._log(log_type, msg, Level.WARN)

    def error(self, ctx, log_type: Type, msg: str) -> None:
        self._log(log_type, msg, Level.ERROR)

    def fatal(self, ctx, log_type: Type, msg: str) -> None:
        self._log(log_type, msg, Level.FATAL)

    def access_log(self, ctx, access: AccessLogType) -> None:
        """Log an access entry."""
        session_id = get_session_id()
        unix_ms, log_time = _get_timestamp()

        entry = {
            "timestamp": unix_ms,
            "log_time": log_time,
            "level": Level.INFO.value,
            "type": Type.ACCESS.value,
            "host": self._host,
            "message": _truncate_message(f"{access.method} {access.path}"),
            "session_id": session_id,
            "method": access.method,
            "path": access.path,
            "request_header": access.request_header,
            "request_params": access.request_params,
            "request_body": access.request_body,
            "response_body": access.response_body,
            "http_status": access.http_status,
            "latency_ms": access.latency_ms,
        }

        self._write_entry(Type.ACCESS, entry)

    def ext_api_log(self, ctx, ext_api: ExtAPILogType) -> None:
        """Log an external API call."""
        session_id = get_session_id()
        unix_ms, log_time = _get_timestamp()

        entry = {
            "timestamp": unix_ms,
            "log_time": log_time,
            "level": Level.INFO.value,
            "type": Type.EXT_API.value,
            "host": self._host,
            "message": _truncate_message(f"{ext_api.api_name} {ext_api.url}"),
            "session_id": session_id,
            "api_name": ext_api.api_name,
            "url": ext_api.url,
            "full_url": ext_api.full_url,
            "request_header": ext_api.request_header,
            "request_params": ext_api.request_params,
            "request_body": ext_api.request_body,
            "response_body": ext_api.response_body,
            "http_status": ext_api.http_status,
            "latency_ms": ext_api.latency_ms,
        }

        self._write_entry(Type.EXT_API, entry)

    def websocket_log(self, ctx, ws) -> None:
        """Log a WebSocket frame (send or recv)."""
        from .types import WebSocketLog as WebSocketLogType
        session_id = get_session_id()
        unix_ms, log_time = _get_timestamp()

        entry = {
            "timestamp": unix_ms,
            "log_time": log_time,
            "level": Level.INFO.value,
            "type": Type.WEBSOCKET.value,
            "host": self._host,
            "message": _truncate_message(f"{ws.url} {ws.event_type} {ws.direction}"),
            "session_id": session_id,
            "url": ws.url,
            "full_url": ws.full_url,
            "event_type": ws.event_type,
            "direction": ws.direction,
            "frame": ws.frame,
            "latency_ms": ws.latency_ms,
        }

        self._write_entry(Type.WEBSOCKET, entry)

    def sql_log(self, ctx, sql: SQLLogType) -> None:
        """Log a SQL execution."""
        session_id = get_session_id()
        unix_ms, log_time = _get_timestamp()

        entry = {
            "timestamp": unix_ms,
            "log_time": log_time,
            "level": Level.INFO.value,
            "type": Type.SQL.value,
            "host": self._host,
            "message": _truncate_message(sql.statement),
            "session_id": session_id,
            "statement": sql.statement,
            "rows_affected": sql.rows_affected,
            "latency_ms": sql.latency_ms,
        }

        self._write_entry(Type.SQL, entry)

    def close(self) -> None:
        """Close all file handles."""
        with self._lock:
            for f in self._files.values():
                if f is not None:
                    f.close()
            self._files.clear()


_default_logger: Optional[Logger] = None


def init_log(config_path: str = "") -> Logger:
    """Initialize global logger from config file."""
    global _default_logger
    _default_logger = Logger("/var/log/app", list(Type))
    return _default_logger


def init(output_dir: str, *types: Type) -> Logger:
    """Legacy init function - use init_log() instead."""
    global _default_logger
    _default_logger = Logger(output_dir, list(types))
    return _default_logger


def close() -> None:
    """Close the global logger."""
    global _default_logger
    if _default_logger is not None:
        _default_logger.close()
        _default_logger = None


def info(ctx, log_type: Type, msg: str) -> None:
    if _default_logger:
        _default_logger.info(ctx, log_type, msg)


def debug(ctx, log_type: Type, msg: str) -> None:
    if _default_logger:
        _default_logger.debug(ctx, log_type, msg)


def warn(ctx, log_type: Type, msg: str) -> None:
    if _default_logger:
        _default_logger.warn(ctx, log_type, msg)


def error(ctx, log_type: Type, msg: str) -> None:
    if _default_logger:
        _default_logger.error(ctx, log_type, msg)


def fatal(ctx, log_type: Type, msg: str) -> None:
    if _default_logger:
        _default_logger.fatal(ctx, log_type, msg)


@contextmanager
def session(session_id: Optional[str] = None):
    """
    Context manager for setting session ID.
    Usage:
        with log.session("my-session"):
            log.info(None, log.Type.ROOT, "message")
    """
    from .context import get_session_id, set_session_id
    _session_id = session_id or str(uuid.uuid4())
    set_session_id(_session_id)
    try:
        yield _session_id
    finally:
        set_session_id("")
