"""Unit tests for the Python logging SDK."""
import json
import os
import tempfile
import uuid
from pathlib import Path

import pytest

from log import Type, Level, AccessLog, ExtAPILog, SQLLog
from log import Logger, init_log, close, session, get_session_id


@pytest.fixture
def temp_dir():
    with tempfile.TemporaryDirectory() as tmpdir:
        yield tmpdir


@pytest.fixture
def logger(temp_dir):
    logger = Logger(temp_dir, [Type.ROOT, Type.ACCESS, Type.SQL, Type.EXT_API, Type.SYSTEM])
    yield logger
    logger.close()


def test_logger_creates_files(temp_dir):
    logger = Logger(temp_dir, [Type.ROOT, Type.SYSTEM])

    for log_type in [Type.ROOT, Type.SYSTEM]:
        filepath = os.path.join(temp_dir, log_type.filename())
        assert os.path.exists(filepath)

    logger.close()


def test_basic_log_entry(logger, temp_dir):
    with session("test-session"):
        logger.info(None, Type.ROOT, "test message")

    log_path = Path(temp_dir) / Type.ROOT.filename()
    content = log_path.read_text()
    lines = content.strip().split("\n")

    entry = json.loads(lines[-1])
    assert entry["type"] == "root"
    assert entry["level"] == "INFO"
    assert entry["message"] == "test message"
    assert entry["session_id"] == "test-session"


def test_session_context():
    new_id = str(uuid.uuid4())
    with session(new_id):
        assert get_session_id() == new_id


def test_auto_generate_session_id(logger, temp_dir):
    logger.info(None, Type.ROOT, "auto-gen session")

    log_path = Path(temp_dir) / Type.ROOT.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    session_id = entry["session_id"]
    assert len(session_id) == 36
    assert session_id.count("-") == 4


def test_message_truncation(logger, temp_dir):
    long_msg = "a" * 70000
    logger.info(None, Type.ROOT, long_msg)

    log_path = Path(temp_dir) / Type.ROOT.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    msg = entry["message"]
    assert msg.endswith("...(truncated)")
    assert len(msg) <= 65536


def test_access_log(logger, temp_dir):
    with session("access-session"):
        logger.access_log(None, AccessLog(
            method="POST",
            path="/api/trade",
            request_header={"Content-Type": "application/json"},
            request_params={"symbol": "BTCUSDT", "side": "BUY"},
            request_body='{"symbol":"BTCUSDT"}',
            response_body='{"orderId":12345}',
            http_status=200,
            latency_ms=42
        ))

    log_path = Path(temp_dir) / Type.ACCESS.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    assert entry["type"] == "access"
    assert entry["method"] == "POST"
    assert entry["path"] == "/api/trade"
    assert entry["http_status"] == 200
    assert entry["latency_ms"] == 42
    assert entry["request_params"] == {"symbol": "BTCUSDT", "side": "BUY"}


def test_ext_api_log(logger, temp_dir):
    with session("ext-api-session"):
        logger.ext_api_log(None, ExtAPILog(
            api_name="Binance",
            url="GET /api/v3/account",
            full_url="https://api.binance.com/api/v3/account",
            request_header={"X-MBX-APIKEY": "test-key"},
            request_params={"recvWindow": 5000},
            request_body="",
            response_body='{"balances":[{"asset":"BTC"}]}',
            http_status=200,
            latency_ms=150
        ))

    log_path = Path(temp_dir) / Type.EXT_API.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    assert entry["type"] == "ext_api"
    assert entry["api_name"] == "Binance"
    assert entry["latency_ms"] == 150
    assert entry["url"] == "GET /api/v3/account"
    assert entry["full_url"] == "https://api.binance.com/api/v3/account"
    assert entry["request_params"] == {"recvWindow": 5000}


def test_access_log_optional_new_fields_default(logger, temp_dir):
    """proposal: new fields optional; omitting them uses empty params and 0 latency."""
    with session("access-optional"):
        logger.access_log(None, AccessLog(
            method="GET",
            path="/health",
            request_header={},
            request_body="",
            response_body="ok",
            http_status=200,
        ))

    log_path = Path(temp_dir) / Type.ACCESS.filename()
    entry = json.loads(log_path.read_text().strip())
    assert entry["request_params"] == {}
    assert entry["latency_ms"] == 0


def test_ext_api_log_optional_request_params_default(logger, temp_dir):
    with session("ext-api-optional"):
        logger.ext_api_log(None, ExtAPILog(
            api_name="X",
            url="GET /api/x",
            request_header={},
            request_body="",
            response_body="{}",
            http_status=200,
            latency_ms=1,
        ))

    log_path = Path(temp_dir) / Type.EXT_API.filename()
    entry = json.loads(log_path.read_text().strip())
    assert entry["request_params"] == {}


def test_sql_log(logger, temp_dir):
    with session("sql-session"):
        logger.sql_log(None, SQLLog(
            statement="INSERT INTO orders VALUES (1, 'BTCUSDT', 100)",
            rows_affected=1,
            latency_ms=5
        ))

    log_path = Path(temp_dir) / Type.SQL.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    assert entry["type"] == "sql"
    assert entry["statement"] == "INSERT INTO orders VALUES (1, 'BTCUSDT', 100)"
    assert entry["rows_affected"] == 1
    assert entry["latency_ms"] == 5


def test_host_detection(temp_dir, monkeypatch):
    monkeypatch.setenv("HOSTNAME", "test-hostname")
    logger = Logger(temp_dir, [Type.ROOT])
    with session("host-session"):
        logger.info(None, Type.ROOT, "host test")

    log_path = Path(temp_dir) / Type.ROOT.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    assert entry["host"] == "test-hostname"
    logger.close()


def test_global_logger_init_preserves_config_path_semantics(monkeypatch):
    import log.logger as logger_module

    calls = []
    sentinel = object()

    def fake_logger(output_dir, types):
        calls.append((output_dir, types))
        return sentinel

    monkeypatch.setattr(logger_module, "Logger", fake_logger)

    assert init_log("log.json") is sentinel
    assert calls == [("/var/log/app", list(Type))]

    logger_module._default_logger = None


def test_legacy_init_is_not_exported():
    import log
    import log.logger as logger_module

    assert not hasattr(log, "init")
    assert not hasattr(logger_module, "init")


def test_dual_timestamp(logger, temp_dir):
    import time
    logger.info(None, Type.ROOT, "timestamp test")

    log_path = Path(temp_dir) / Type.ROOT.filename()
    content = log_path.read_text()
    entry = json.loads(content.strip())

    assert "timestamp" in entry
    assert "log_time" in entry
    assert isinstance(entry["timestamp"], int)
    assert isinstance(entry["log_time"], str)
