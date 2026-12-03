from __future__ import annotations

import os
import socket
import ssl
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import trustme

from rabbitmq_check import settings


@pytest.fixture(autouse=True)
def _isolated_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Never read or write the real settings file."""
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text("")
    monkeypatch.setattr(settings, "PROJECT_DIR", project)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))


@pytest.fixture
def log() -> list[str]:
    return []


@pytest.fixture
def tcp_server() -> Iterator[int]:
    """A local TCP server that accepts connections and closes them; yields its port."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen()
    stop = threading.Event()

    def serve() -> None:
        srv.settimeout(0.1)
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    yield srv.getsockname()[1]
    stop.set()
    thread.join()
    srv.close()


@pytest.fixture
def closed_port() -> int:
    """A local port nobody listens on."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class Broker:
    host: str
    amqp_port: int
    mqtt_port: int | None
    username: str
    password: str


@pytest.fixture(scope="session")
def broker() -> Broker:
    """The RabbitMQ broker for integration tests, configured via environment variables."""
    port = os.environ.get("RABBITMQ_CHECK_TEST_PORT")
    if not port:
        pytest.skip("set RABBITMQ_CHECK_TEST_PORT to run integration tests against a broker")
    mqtt = os.environ.get("RABBITMQ_CHECK_TEST_MQTT_PORT")
    return Broker(
        host=os.environ.get("RABBITMQ_CHECK_TEST_HOST", "127.0.0.1"),
        amqp_port=int(port),
        mqtt_port=int(mqtt) if mqtt else None,
        username=os.environ.get("RABBITMQ_CHECK_TEST_USER", "guest"),
        password=os.environ.get("RABBITMQ_CHECK_TEST_PASSWORD", "guest"),
    )


@pytest.fixture(scope="session")
def ca() -> trustme.CA:
    return trustme.CA()


@pytest.fixture
def tls_server(ca: trustme.CA, tmp_path: Path) -> Iterator[tuple[int, Path]]:
    """A local TLS server for "localhost"; yields its port and the CA file that signed it."""
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ca.issue_cert("localhost").configure_cert(ctx)
    ca_file = tmp_path / "ca.pem"
    ca.cert_pem.write_to_path(str(ca_file))
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen()
    srv.settimeout(0.1)
    stop = threading.Event()

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            conn.settimeout(5)
            try:
                with ctx.wrap_socket(conn, server_side=True):
                    pass
            except (ssl.SSLError, OSError):
                conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    yield srv.getsockname()[1], ca_file
    stop.set()
    thread.join()
    srv.close()
