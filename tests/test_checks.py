from __future__ import annotations

import ssl
import threading
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import pytest

from rabbitmq_check import checks
from rabbitmq_check.checks import (
    CheckCancelled,
    CheckError,
    Subscription,
    Target,
    build_ssl_context,
    check_transport,
    credentials,
    describe_amqp_message,
    describe_mqtt_message,
    elapsed,
    make_target,
    run_check,
    topic_matches,
)
from rabbitmq_check.settings import AUTH_TLS, Settings


@pytest.mark.parametrize(
    ("pattern", "key", "expected"),
    [
        ("#", "", True),
        ("#", "a.b.c", True),
        ("a.*", "a.b", True),
        ("a.*", "a", False),
        ("a.*", "a.b.c", False),
        ("a.#", "a", True),
        ("a.#", "a.b.c", True),
        ("#.c", "a.b.c", True),
        ("a.#.c", "a.c", True),
        ("a.#.c", "a.x.y.c", True),
        ("a.#.c", "a.x.y", False),
        ("*.b.*", "a.b.c", True),
        ("orders.eu", "orders.us", False),
        ("", "", True),
        ("", "a", False),
    ],
)
def test_topic_matches(pattern: str, key: str, expected: bool) -> None:
    assert topic_matches(pattern, key) is expected


class TestMakeTarget:
    def test_defaults_port_by_protocol(self) -> None:
        t = make_target(Settings(scheme="mqtts", host=" h ", port="", vhost=" "))
        assert t == Target("mqtts", "h", 8883, None)
        assert t.tls
        assert t.protocol == "MQTT"

    def test_amqp(self) -> None:
        t = make_target(Settings(scheme="amqp", host="h", port="1234", vhost="v"))
        assert t == Target("amqp", "h", 1234, "v")
        assert not t.tls
        assert t.protocol == "AMQP"

    @pytest.mark.parametrize(
        ("settings", "message"),
        [
            (Settings(scheme="http"), "Unsupported protocol"),
            (Settings(host=" "), "enter a server host"),
            (Settings(port="abc"), "Invalid port"),
            (Settings(port="0"), "Invalid port"),
            (Settings(port="65536"), "Invalid port"),
        ],
    )
    def test_invalid(self, settings: Settings, message: str) -> None:
        with pytest.raises(CheckError, match=message):
            make_target(settings)


class TestSslContext:
    def test_default_verifies(self) -> None:
        ctx = build_ssl_context(Settings())
        assert ctx.verify_mode == ssl.CERT_REQUIRED
        assert ctx.check_hostname

    def test_verification_disabled(self) -> None:
        ctx = build_ssl_context(Settings(verify_tls=False))
        assert ctx.verify_mode == ssl.CERT_NONE
        assert not ctx.check_hostname

    def test_missing_ca(self, tmp_path: Path) -> None:
        with pytest.raises(CheckError, match="CA file not found"):
            build_ssl_context(Settings(ca_file=str(tmp_path / "ca.pem")))

    def test_client_cert_required(self) -> None:
        with pytest.raises(CheckError, match="no certificate file"):
            build_ssl_context(Settings(auth_mode=AUTH_TLS))

    def test_client_cert_missing(self, tmp_path: Path) -> None:
        with pytest.raises(CheckError, match="Certificate file not found"):
            build_ssl_context(Settings(auth_mode=AUTH_TLS, cert_file=str(tmp_path / "c.crt")))

    def test_client_key_missing(self, tmp_path: Path) -> None:
        cert = tmp_path / "c.crt"
        cert.write_text("x")
        with pytest.raises(CheckError, match="Key file not found"):
            build_ssl_context(Settings(auth_mode=AUTH_TLS, cert_file=str(cert), key_file=str(tmp_path / "k")))


def test_credentials_default_to_guest() -> None:
    assert credentials(Settings()) == ("guest", "guest")
    assert credentials(Settings(username="u", password="p")) == ("u", "p")


def test_elapsed() -> None:
    assert elapsed(checks.time.monotonic()).endswith(" ms")
    assert elapsed(checks.time.monotonic() - 12).endswith(" s")


class TestTransport:
    def test_tcp_ok(self, tcp_server: int, log: list[str]) -> None:
        check_transport(Target("amqp", "127.0.0.1", tcp_server, None), Settings(), None, log.append)
        assert "TCP connected" in log[0]

    def test_tcp_refused(self, closed_port: int, log: list[str]) -> None:
        with pytest.raises(CheckError, match=r"TCP connect to 127\.0\.0\.1"):
            check_transport(Target("amqp", "127.0.0.1", closed_port, None), Settings(), None, log.append)

    def test_tls_handshake_fails(self, tcp_server: int, log: list[str]) -> None:
        p = Settings(verify_tls=False)
        with pytest.raises(CheckError, match="TLS handshake failed"):
            check_transport(Target("amqps", "127.0.0.1", tcp_server, None), p, build_ssl_context(p), log.append)


class TestRunCheck:
    def test_no_host(self, log: list[str]) -> None:
        assert run_check(Settings(host=""), log.append) is False
        assert "enter a server host" in log[-1]

    def test_tls_auth_needs_tls(self, log: list[str]) -> None:
        assert run_check(Settings(auth_mode=AUTH_TLS), log.append) is False
        assert "needs a TLS protocol (amqps)" in log[-1]

    def test_subscribe_needs_queue(self, log: list[str]) -> None:
        assert run_check(Settings(), log.append, sub=Subscription()) is False
        assert "enter the queue" in log[-1]

    def test_connection_refused(self, closed_port: int, log: list[str]) -> None:
        assert run_check(Settings(host="127.0.0.1", port=str(closed_port), vhost="v"), log.append) is False
        assert "vhost 'v'" in log[0]
        assert "TCP connect" in log[-1]

    def test_tls_setup_error(self, tmp_path: Path, log: list[str]) -> None:
        cert = tmp_path / "c.crt"
        cert.write_text("not a certificate")
        p = Settings(scheme="amqps", auth_mode=AUTH_TLS, cert_file=str(cert))
        assert run_check(p, log.append) is False
        assert "TLS setup error" in log[-1]

    def test_unexpected_error(self, monkeypatch: pytest.MonkeyPatch, log: list[str]) -> None:
        def boom(*_args: object) -> None:
            raise ZeroDivisionError("oops")

        monkeypatch.setattr(checks, "check_transport", boom)
        assert run_check(Settings(), log.append) is False
        assert "ZeroDivisionError: oops" in log[-1]

    @pytest.mark.parametrize("scheme", ["amqp", "mqtt"])
    def test_dispatch_and_cancel(self, monkeypatch: pytest.MonkeyPatch, log: list[str], scheme: str) -> None:
        cancel = threading.Event()
        called: list[str] = []
        monkeypatch.setattr(checks, "check_transport", lambda *_a: None)

        def fake(name: str) -> Callable[..., None]:
            def check(*_args: object) -> None:
                called.append(name)
                if name == "mqtt":
                    cancel.set()

            return check

        monkeypatch.setattr(checks, "check_amqp", fake("amqp"))
        monkeypatch.setattr(checks, "check_mqtt", fake("mqtt"))
        if scheme == "mqtt":
            with pytest.raises(CheckCancelled):
                run_check(Settings(scheme=scheme), log.append, cancel)
        else:
            assert run_check(Settings(scheme=scheme), log.append, cancel) is True
        assert called == [scheme]


def test_subscription_counts() -> None:
    started: list[bool] = []
    counts: list[int] = []
    sub = Subscription(on_started=lambda: started.append(True), on_message=counts.append)
    sub.started()
    assert sub.listening
    assert started == [True]
    assert sub.count_message() == 1
    assert sub.count_message() == 2
    assert counts == [1, 2]


class TestDescribe:
    def test_amqp_message(self) -> None:
        method = SimpleNamespace(exchange="ex", routing_key="a.b", redelivered=True)
        props = SimpleNamespace(
            content_type="text/plain",
            delivery_mode=2,
            priority=None,
            timestamp=0,
            message_id=b"id-1",
            headers={"h": b"v"},
        )
        text = describe_amqp_message(3, method, props, b"hello\r\nworld\x1b[31m")
        assert "#3" in text
        assert "exchange 'ex'" in text
        assert "redelivered" in text
        assert "persistent" in text
        assert "message_id=id-1" in text
        assert "headers: h=v" in text
        assert "hello\n    world" in text
        assert "\x1b" not in text

    def test_amqp_minimal(self) -> None:
        method = SimpleNamespace(exchange="", routing_key="", redelivered=False)
        props = SimpleNamespace(delivery_mode=9, timestamp=10**20, headers=None)
        text = describe_amqp_message(1, method, props, b"")
        assert "default exchange" in text
        assert "(empty routing key)" in text
        assert "delivery_mode=9" in text
        assert "(empty body)" in text

    def test_binary_and_long_body(self) -> None:
        msg = SimpleNamespace(topic="t/x", qos=1, retain=True, payload=bytes(range(200)))
        text = describe_mqtt_message(1, msg)
        assert "retained" in text
        assert "binary:" in text
        assert text.endswith("…")
        long = describe_mqtt_message(2, SimpleNamespace(topic="t", qos=0, retain=False, payload=b"x" * 1500))
        assert "500 more characters" in long

    def test_markup_is_escaped(self) -> None:
        msg = SimpleNamespace(topic="[b]t", qos=0, retain=False, payload=b"[red]x")
        text = describe_mqtt_message(1, msg)
        assert "\\[b]t" in text
        assert "\\[red]x" in text


def test_error_reasons() -> None:
    assert checks._broker_reply(SimpleNamespace(reply_text="NOT_FOUND")) == "NOT_FOUND"  # type: ignore[arg-type]
    assert checks._broker_reply(ValueError("v")) == "v"
    wrapped = SimpleNamespace(exceptions=[ValueError("first"), KeyError("last")])
    assert checks._pika_reason(wrapped) == "'last'"  # type: ignore[arg-type]
    assert checks._pika_reason(RuntimeError()) == "RuntimeError()"
    assert checks._decode(b"x") == "x"
    assert checks._decode(None) == ""
    assert checks._decode(5) == "5"


class TestTls:
    def test_handshake_verified(self, tls_server: tuple[int, Path], log: list[str]) -> None:
        port, ca_file = tls_server
        p = Settings(ca_file=str(ca_file))
        check_transport(Target("amqps", "localhost", port, None), p, build_ssl_context(p), log.append)
        assert "TLS handshake OK" in log[1]
        assert "server cert:" in log[2]
        assert "valid until" in log[4]

    def test_untrusted_certificate(self, tls_server: tuple[int, Path], log: list[str]) -> None:
        port, _ca_file = tls_server
        p = Settings()
        with pytest.raises(CheckError, match="certificate verification failed"):
            check_transport(Target("amqps", "localhost", port, None), p, build_ssl_context(p), log.append)

    def test_verification_disabled(self, tls_server: tuple[int, Path], log: list[str]) -> None:
        port, _ca_file = tls_server
        p = Settings(verify_tls=False)
        check_transport(Target("amqps", "localhost", port, None), p, build_ssl_context(p), log.append)
        assert "NOT verified" in log[-1]
