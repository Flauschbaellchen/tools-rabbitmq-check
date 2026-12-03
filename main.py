#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "textual>=8.2.8",
#     "pika>=1.5.1",
#     "paho-mqtt>=2.2.0",
# ]
# ///
"""RabbitMQ connection checker for AMQP 0-9-1 and MQTT, as a Textual TUI.

Run:  uv run main.py      (or: pip install -r requirements.txt && python main.py)

Protocols (port is preset when the protocol is chosen):
    amqp  5672  AMQP (plain)      amqps 5671  AMQP over TLS
    mqtt  1883  MQTT (plain)      mqtts 8883  MQTT over TLS

Optionally, after connecting, it subscribes and shows incoming messages:
AMQP reads a queue (by default it only peeks, leaving the messages in it;
consuming removes them) and filters by routing key pattern; MQTT subscribes to a topic filter.

The last used inputs (everything except the password) are kept in
.config next to this script and prefilled on startup.
"""
from __future__ import annotations

import configparser
import contextlib
import functools
import logging
import os
import re
import socket
import ssl
import textwrap
import threading
import time
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from queue import Empty, SimpleQueue
from typing import Callable

from rich.markup import escape
from textual import on
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.theme import Theme
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.widgets import (
    Button,
    Checkbox,
    Input,
    Label,
    RichLog,
    Select,
)

CONFIG_PATH = Path(__file__).resolve().with_name(".config")
CONFIG_SECTION = "connection"
NOT_SAVED = {"password"}  # confidential – never written to the config file
AUTH_PASSWORD = "password"
AUTH_TLS = "tls"
# protocol -> (default port, description)
PROTOCOLS = {
    "amqp": (5672, "AMQP (plain)"),
    "amqps": (5671, "AMQP over TLS"),
    "mqtt": (1883, "MQTT (plain)"),
    "mqtts": (8883, "MQTT over TLS"),
}
DEFAULT_TOPIC = "#"  # topic pattern used when the field is empty: all messages
DEFAULT_MAX_MESSAGES = 100
MAX_PREFETCH = 65535  # AMQP prefetch_count is a 16-bit value
BODY_PREVIEW = 1000  # characters of a message body shown in the log
TOPIC_HINTS = {
    "AMQP": "# = all, e.g. orders.*.eu",
    "MQTT": "# = all, e.g. sensors/+/temp",
}

# pika/paho log to the root logger; keep that output from corrupting the TUI.
for _name in ("pika", "paho"):
    _logger = logging.getLogger(_name)
    _logger.addHandler(logging.NullHandler())
    _logger.propagate = False


@dataclass
class Settings:
    scheme: str = "amqp"
    host: str = "localhost"
    port: str = "5672"
    vhost: str = ""
    auth_mode: str = AUTH_PASSWORD
    username: str = ""
    password: str = ""
    ca_file: str = ""
    cert_file: str = ""
    key_file: str = ""
    verify_tls: bool = True
    timeout: float = 5.0
    queue: str = ""  # AMQP queue to subscribe to
    topic: str = ""  # routing key pattern (AMQP) / topic filter (MQTT); empty = DEFAULT_TOPIC
    max_messages: int = DEFAULT_MAX_MESSAGES
    peek: bool = True  # AMQP: leave the messages in the queue (the safe default)


def load_settings() -> Settings:
    """Read the last used settings; fall back to defaults for anything missing/invalid."""
    s = Settings()
    cp = configparser.ConfigParser(interpolation=None)
    try:
        cp.read(CONFIG_PATH, encoding="utf-8")
    except configparser.Error:
        return s
    if not cp.has_section(CONFIG_SECTION):
        return s
    sec = cp[CONFIG_SECTION]
    for f in fields(Settings):
        if f.name in NOT_SAVED or f.name not in sec:
            continue
        default = getattr(Settings, f.name)
        try:
            if isinstance(default, bool):
                value = sec.getboolean(f.name)
            elif isinstance(default, float):
                value = float(sec[f.name])
            elif isinstance(default, int):
                value = int(sec[f.name])
            else:
                value = sec[f.name]
        except ValueError:
            continue
        setattr(s, f.name, value)
    if s.scheme not in PROTOCOLS:
        s.scheme = Settings.scheme
    if s.auth_mode not in (AUTH_PASSWORD, AUTH_TLS):
        s.auth_mode = AUTH_PASSWORD
    if s.max_messages < 1:
        s.max_messages = DEFAULT_MAX_MESSAGES
    return s


def save_settings(s: Settings) -> bool:
    """Write non-confidential settings; returns True if the file was changed."""
    values = {k: str(v) for k, v in asdict(s).items() if k not in NOT_SAVED}
    values["timeout"] = f"{s.timeout:g}"
    cp = configparser.ConfigParser(interpolation=None)
    try:
        cp.read(CONFIG_PATH, encoding="utf-8")
    except configparser.Error:
        cp = configparser.ConfigParser(interpolation=None)
    if cp.has_section(CONFIG_SECTION) and dict(cp[CONFIG_SECTION]) == values:
        return False
    out = configparser.ConfigParser(interpolation=None)
    out[CONFIG_SECTION] = values
    with open(CONFIG_PATH, "w", encoding="utf-8") as fh:
        fh.write("# Last used settings of main.py (password is never stored)\n")
        out.write(fh)
    return True


# --------------------------------------------------------------------------- #
# Connection checks (run in a worker thread)
# --------------------------------------------------------------------------- #
class CheckError(Exception):
    pass


class CheckCancelled(Exception):
    """Raised inside the worker when the user interrupted the running check."""


def _raise_if_cancelled(cancel: threading.Event | None) -> None:
    if cancel is not None and cancel.is_set():
        raise CheckCancelled


class Subscription:
    """A subscription to run after the connection check, shared with the UI.

    The UI sets `stop` to end it gracefully. The worker counts the messages and
    reports through the callbacks, which run in the worker thread.
    """

    def __init__(
        self,
        on_started: Callable[[], None] = lambda: None,
        on_message: Callable[[int], None] = lambda _n: None,
    ) -> None:
        self.stop = threading.Event()
        self.listening = False
        self.received = 0  # messages shown
        self.skipped = 0  # messages that did not match the topic pattern (AMQP)
        self._on_started = on_started
        self._on_message = on_message

    def started(self) -> None:
        self.listening = True
        self._on_started()

    def count_message(self) -> int:
        self.received += 1
        self._on_message(self.received)
        return self.received


def topic_matches(pattern: str, routing_key: str) -> bool:
    """Match a routing key the way a topic exchange does: words are separated
    by '.', '*' matches exactly one word and '#' zero or more words."""
    pat = pattern.split(".") if pattern else []
    key = routing_key.split(".") if routing_key else []

    @functools.cache
    def match(i: int, j: int) -> bool:
        if i == len(pat):
            return j == len(key)
        if pat[i] == "#":
            return match(i + 1, j) or (j < len(key) and match(i, j + 1))
        return j < len(key) and pat[i] in ("*", key[j]) and match(i + 1, j + 1)

    return match(0, 0)


@dataclass
class Target:
    scheme: str
    host: str
    port: int
    vhost: str | None

    @property
    def tls(self) -> bool:
        return self.scheme.endswith("s")

    @property
    def protocol(self) -> str:
        return "AMQP" if self.scheme.startswith("amqp") else "MQTT"


def make_target(p: Settings) -> Target:
    if p.scheme not in PROTOCOLS:
        raise CheckError(f"Unsupported protocol '{p.scheme}'")
    host = p.host.strip()
    if not host:
        raise CheckError("Please enter a server host")
    try:
        port = int(p.port) if p.port.strip() else PROTOCOLS[p.scheme][0]
        if not 0 < port < 65536:
            raise ValueError
    except ValueError:
        raise CheckError(f"Invalid port '{p.port}'") from None
    return Target(p.scheme, host, port, p.vhost.strip() or None)


def _path(p: str) -> str:
    return os.path.expanduser(p.strip())


def build_ssl_context(p: Settings) -> ssl.SSLContext:
    ca = _path(p.ca_file)
    if ca and not os.path.isfile(ca):
        raise CheckError(f"CA file not found: {ca}")
    ctx = ssl.create_default_context(cafile=ca or None)
    # Python 3.13+ enables strict X.509 checks that reject many internal CAs
    # (e.g. missing keyUsage). Chain + hostname are still fully verified.
    ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
    if not p.verify_tls:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    if p.auth_mode == AUTH_TLS:
        cert, key = _path(p.cert_file), _path(p.key_file)
        if not cert:
            raise CheckError("TLS client certificate auth selected, but no certificate file given")
        for label, f in (("Certificate", cert), ("Key", key)):
            if f and not os.path.isfile(f):
                raise CheckError(f"{label} file not found: {f}")
        ctx.load_cert_chain(cert, key or None)
    return ctx


def credentials(p: Settings) -> tuple[str, str]:
    return (p.username or "guest", p.password or "guest")


def check_transport(t: Target, p: Settings, ctx: ssl.SSLContext | None, log: Callable[[str], None]) -> None:
    """Plain TCP connect + optional TLS handshake, to pinpoint network/TLS problems."""
    start = time.monotonic()
    try:
        sock = socket.create_connection((t.host, t.port), timeout=p.timeout)
    except OSError as e:
        raise CheckError(f"TCP connect to {t.host}:{t.port} failed: {e}") from None
    with sock:
        peer = sock.getpeername()[0]
        log(f"[green]✔[/] TCP connected to {escape(t.host)} ({peer}):{t.port} in {_elapsed(start)}")
        if ctx is None:
            return
        start = time.monotonic()
        try:
            with ctx.wrap_socket(sock, server_hostname=t.host) as tls:
                log(f"[green]✔[/] TLS handshake OK in {_elapsed(start)}: {tls.version()}, {tls.cipher()[0]}")
                cert = tls.getpeercert()
                if cert:
                    subject = ", ".join(f"{k}={v}" for rdn in cert.get("subject", ()) for k, v in rdn)
                    issuer = ", ".join(f"{k}={v}" for rdn in cert.get("issuer", ()) for k, v in rdn)
                    log(f"  server cert: {escape(subject)}")
                    log(f"  issuer:      {escape(issuer)}")
                    log(f"  valid until: {cert.get('notAfter')}")
                elif not p.verify_tls:
                    log("  [yellow]server certificate NOT verified (verification disabled)[/]")
        except ssl.SSLCertVerificationError as e:
            raise CheckError(f"TLS certificate verification failed: {e.verify_message} ({e.reason})") from None
        except (ssl.SSLError, OSError) as e:
            raise CheckError(f"TLS handshake failed: {e}") from None


def check_amqp(
    t: Target,
    p: Settings,
    ctx: ssl.SSLContext | None,
    log: Callable[[str], None],
    cancel: threading.Event | None = None,
    sub: Subscription | None = None,
) -> None:
    import pika
    from pika.credentials import ExternalCredentials, PlainCredentials

    if p.auth_mode == AUTH_TLS:
        creds = ExternalCredentials()
        log("AMQP login via SASL EXTERNAL (client certificate)")
    else:
        user, pw = credentials(p)
        creds = PlainCredentials(user, pw)
        log(f"AMQP login via PLAIN as '{escape(user)}'")

    params = pika.ConnectionParameters(
        host=t.host,
        port=t.port,
        virtual_host=t.vhost or "/",
        credentials=creds,
        ssl_options=pika.SSLOptions(ctx, server_hostname=t.host) if ctx else None,
        connection_attempts=1,
        socket_timeout=p.timeout,
        stack_timeout=p.timeout * 2,
        blocked_connection_timeout=p.timeout,
    )
    start = time.monotonic()
    try:
        conn = pika.Connection(params, timeout=p.timeout * 2)
    except pika.exceptions.ProbableAuthenticationError as e:
        raise CheckError(f"Authentication failed: {_pika_reason(e)}") from None
    except pika.exceptions.ProbableAccessDeniedError as e:
        raise CheckError(f"Access denied to vhost '{t.vhost or '/'}': {_pika_reason(e)}") from None
    except (pika.exceptions.AMQPError, TimeoutError) as e:
        raise CheckError(f"AMQP connection failed: {type(e).__name__}: {_pika_reason(e)}") from None
    try:
        log(f"[green]✔[/] AMQP connection open to vhost '{escape(t.vhost or '/')}' in {_elapsed(start)}")
        # The underlying SelectConnection; pika offers no public accessor.
        props = getattr(getattr(conn, "_connection", None), "server_properties", None) or {}
        info = {k: _decode(props.get(k)) for k in ("product", "version", "cluster_name", "platform")}
        info = {k: v for k, v in info.items() if v}
        if info:
            log("  server: " + escape(", ".join(f"{k}={v}" for k, v in info.items())))
        ch = conn.channel(timeout=p.timeout)
        log(f"[green]✔[/] channel {ch.channel_number} opened")
        if sub is None:
            ch.close()
        else:
            subscribe_amqp(conn, ch, p, log, cancel, sub)
    finally:
        # The connection may already be gone (lost while subscribed); don't
        # let closing it hide the error that is being raised.
        if conn.is_open:
            with contextlib.suppress(pika.exceptions.AMQPError):
                conn.close()


def subscribe_amqp(
    conn,
    ch,
    p: Settings,
    log: Callable[[str], None],
    cancel: threading.Event | None,
    sub: Subscription,
) -> None:
    """Consume from the queue until stopped, the message limit, or an error.

    Only in consume mode, and only for messages matching the pattern, are
    messages acknowledged (removed from the queue). Every other message stays
    unacknowledged and is handed back with an explicit nack at the end: unlike
    closing the channel, that leaves a quorum queue's delivery count as it was.
    """
    import pika

    queue, pattern = p.queue.strip(), p.topic.strip() or DEFAULT_TOPIC
    try:
        info = ch.queue_declare(queue, passive=True).method
    except pika.exceptions.ChannelClosedByBroker as e:
        raise CheckError(f"Cannot use queue '{queue}': {_broker_reply(e)}") from None
    log(
        f"  queue '{_clean(queue)}': {info.message_count} message(s) ready,"
        f" {info.consumer_count} other consumer(s)"
    )
    if info.consumer_count:
        log(
            "  [yellow]the queue spreads messages across all its consumers,"
            " so not every message will show up here"
            + ("" if p.peek else "; the ones consumed here never reach the other consumers")
            + "[/]"
        )
    prefetch = min(p.max_messages, MAX_PREFETCH)
    ch.basic_qos(prefetch_count=prefetch)

    # pika runs on_message on its own consumer thread; this thread only waits.
    held = 0  # delivered but not acknowledged: handed back to the queue at the end
    reason: str | None = None  # why the subscription ends
    ended = threading.Event()  # set together with reason
    channel_error: list[BaseException] = []  # why the broker closed the channel

    def on_message(_ch, method, props, body: bytes) -> None:
        nonlocal held, reason
        if reason is not None or (cancel is not None and cancel.is_set()):
            held += 1  # arrived after the end: leave it in the queue
            return
        if not topic_matches(pattern, method.routing_key or ""):
            sub.skipped += 1
            held += 1
        else:
            n = sub.count_message()
            log(describe_amqp_message(n, method, props, body))
            if p.peek:
                held += 1
            else:
                ch.basic_ack(method.delivery_tag)
        if sub.received >= p.max_messages:
            reason = f"Reached the limit of {p.max_messages} message(s)"
        elif held >= prefetch:
            reason = (
                f"{held} message(s) held unacknowledged ({sub.skipped} not matching the pattern),"
                " which is the prefetch limit: the broker sends no more until they are released"
            )
        if reason is not None:
            ended.set()

    def on_cancelled(_frame) -> None:
        nonlocal reason
        reason = reason or "The broker cancelled the subscription (queue deleted?)"
        ended.set()

    def on_channel_closed(_ch, exc: BaseException) -> None:
        channel_error.append(exc)

    ch.add_on_cancel_callback(on_cancelled)
    # The thread-safe Channel has no close callback of its own; the wrapped
    # pika channel's tells why the broker closed it.
    with contextlib.suppress(AttributeError):
        ch._channel.add_on_close_callback(on_channel_closed)
    try:
        tag = ch.basic_consume(queue, on_message)
    except pika.exceptions.ChannelClosedByBroker as e:
        raise CheckError(f"Cannot consume from queue '{queue}': {_broker_reply(e)}") from None
    mode = "peek: messages stay in the queue" if p.peek else "consume: messages shown are removed from the queue"
    log(f"[green]✔[/] subscribed to queue '{_clean(queue)}', pattern '{_clean(pattern)}' ({mode})")
    sub.started()
    try:
        while not ended.wait(0.2):
            _raise_if_cancelled(cancel)
            if sub.stop.is_set():
                reason = "Stopped"
                break
            if not conn.is_open:
                lost = getattr(conn, "_closed_reason", None)
                raise CheckError(f"Connection lost: {_pika_reason(lost) if lost else 'closed'}")
            if not ch.is_open:
                if channel_error and isinstance(channel_error[0], pika.exceptions.ChannelClosedByBroker):
                    raise CheckError(f"The broker closed the channel: {_broker_reply(channel_error[0])}")
                raise CheckError("The channel was closed")
    finally:
        _release(ch, tag, held)
    log(f"■ {escape(reason)}")
    if held:
        log(f"  {held} unacknowledged message(s) returned to the queue")


def _release(ch, consumer_tag: str, held: int) -> None:
    """Cancel the consumer, then hand unacknowledged messages back to the queue.

    Cancelling first keeps the broker from delivering the returned messages
    to this consumer again. If this fails, the broker still returns them when
    the connection closes.
    """
    import pika

    if not ch.is_open:
        return
    with contextlib.suppress(pika.exceptions.AMQPError):
        ch.basic_cancel(consumer_tag)
        if held:
            ch.basic_nack(delivery_tag=0, multiple=True, requeue=True)


def check_mqtt(
    t: Target,
    p: Settings,
    ctx: ssl.SSLContext | None,
    log: Callable[[str], None],
    cancel: threading.Event | None = None,
    sub: Subscription | None = None,
) -> None:
    import paho.mqtt.client as mqtt
    from paho.mqtt.enums import CallbackAPIVersion

    client = mqtt.Client(
        callback_api_version=CallbackAPIVersion.VERSION2,
        client_id=f"rmq-check-{os.getpid()}-{int(time.time())}",
        protocol=mqtt.MQTTv311,
    )
    client.connect_timeout = p.timeout
    if ctx:
        client.tls_set_context(ctx)

    if p.auth_mode == AUTH_TLS:
        log("MQTT login via client certificate (no username)")
    else:
        user, pw = credentials(p)
        # RabbitMQ MQTT plugin selects the vhost via "vhost:username".
        if t.vhost and ":" not in user:
            user = f"{t.vhost}:{user}"
        client.username_pw_set(user, pw)
        log(f"MQTT login as '{escape(user)}'")

    result: dict = {}
    done = threading.Event()  # CONNACK received (or disconnected before it)
    lost = threading.Event()  # the connection is closed

    def on_connect(_c, _u, _flags, reason_code, _props):
        result["rc"] = reason_code
        done.set()

    def on_disconnect(_c, _u, _flags, reason_code, _props):
        result.setdefault("rc", reason_code)
        result["disconnect"] = reason_code
        done.set()
        lost.set()

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    start = time.monotonic()
    try:
        client.connect(t.host, t.port, keepalive=30)
    except ssl.SSLError as e:
        raise CheckError(f"TLS error during MQTT connect: {e}") from None
    except OSError as e:
        raise CheckError(f"MQTT connect failed: {e}") from None
    client.loop_start()
    try:
        deadline = time.monotonic() + p.timeout
        while not done.wait(min(0.1, max(0.0, deadline - time.monotonic()))):
            _raise_if_cancelled(cancel)
            if time.monotonic() >= deadline:
                break
        if not done.is_set():
            raise CheckError(f"No CONNACK from broker within {p.timeout:g}s")
        rc = result["rc"]
        if rc.is_failure:
            raise CheckError(f"Broker refused MQTT connection: {rc}")
        log(f"[green]✔[/] MQTT CONNACK accepted in {_elapsed(start)}")
        if sub is not None:
            subscribe_mqtt(client, p, log, cancel, sub, lost, result)
    finally:
        client.disconnect()
        client.loop_stop()


def subscribe_mqtt(
    client,
    p: Settings,
    log: Callable[[str], None],
    cancel: threading.Event | None,
    sub: Subscription,
    lost: threading.Event,
    result: dict,
) -> None:
    """Subscribe to the topic filter and show messages until stopped or the limit.

    The broker gives the subscription a queue of its own (removed again on
    disconnect, as the session is clean), so other consumers are not affected.
    """
    import paho.mqtt.client as mqtt

    topic = p.topic.strip() or DEFAULT_TOPIC
    inbox: SimpleQueue = SimpleQueue()  # filled by paho's network thread
    acked = threading.Event()
    granted: list = []

    def on_subscribe(_c, _u, _mid, reason_codes, _props):
        granted.extend(reason_codes)
        acked.set()

    client.on_subscribe = on_subscribe
    client.on_message = lambda _c, _u, msg: inbox.put(msg)
    try:
        rc, _mid = client.subscribe(topic, qos=1)
    except ValueError as e:
        raise CheckError(f"Invalid MQTT topic filter '{topic}': {e}") from None
    if rc != mqtt.MQTT_ERR_SUCCESS:
        raise CheckError(f"MQTT subscribe failed: {mqtt.error_string(rc)}")
    deadline = time.monotonic() + p.timeout
    while not acked.wait(0.1):
        _raise_if_cancelled(cancel)
        if lost.is_set():
            raise CheckError(f"Broker closed the connection on subscribe: {result.get('disconnect')}")
        if time.monotonic() >= deadline:
            raise CheckError(f"No SUBACK from broker within {p.timeout:g}s")
    if not granted or granted[0].is_failure:
        raise CheckError(f"Broker refused the subscription to '{topic}' (check the user's read permissions)")
    log(f"[green]✔[/] subscribed to topic filter '{_clean(topic)}' (QoS {granted[0].value})")
    sub.started()
    reason = None
    while reason is None:
        _raise_if_cancelled(cancel)
        if sub.stop.is_set():
            reason = "Stopped"
            break
        try:
            msg = inbox.get(timeout=0.2)
        except Empty:
            if lost.is_set():
                raise CheckError(f"Connection lost: {result.get('disconnect')}") from None
            continue
        n = sub.count_message()
        log(describe_mqtt_message(n, msg))
        if n >= p.max_messages:
            reason = f"Reached the limit of {p.max_messages} message(s)"
    log(f"■ {escape(reason)}")


def run_check(
    p: Settings,
    log: Callable[[str], None],
    cancel: threading.Event | None = None,
    sub: Subscription | None = None,
) -> bool:
    """Run all checks, then the subscription if one is given.

    Raises CheckCancelled if `cancel` gets set in between steps.
    """
    try:
        t = make_target(p)
        if p.auth_mode == AUTH_TLS and not t.tls:
            raise CheckError(f"TLS client certificate auth needs a TLS protocol ({t.scheme}s)")
        if sub is not None and t.protocol == "AMQP" and not p.queue.strip():
            raise CheckError("Please enter the queue to subscribe to")
        log(
            f"[b]{t.protocol}[/] → {escape(t.host)}:{t.port}"
            f"{' (TLS)' if t.tls else ''}"
            f"{f', vhost {escape(t.vhost)!r}' if t.vhost else ''}"
        )
        ctx = build_ssl_context(p) if t.tls else None
        check_transport(t, p, ctx, log)
        _raise_if_cancelled(cancel)
        if t.protocol == "AMQP":
            check_amqp(t, p, ctx, log, cancel, sub)
        else:
            check_mqtt(t, p, ctx, log, cancel, sub)
        _raise_if_cancelled(cancel)
        return True
    except CheckCancelled:
        raise
    except CheckError as e:
        log(f"[red]✘ {escape(str(e))}[/]")
    except ssl.SSLError as e:
        log(f"[red]✘ TLS setup error: {escape(str(e))}[/]")
    except Exception as e:  # noqa: BLE001 - show anything unexpected in the log
        log(f"[red]✘ {type(e).__name__}: {escape(str(e))}[/]")
    return False


def _elapsed(start: float) -> str:
    seconds = time.monotonic() - start
    return f"{seconds * 1000:.0f} ms" if seconds < 10 else f"{seconds:.1f} s"


def _decode(v) -> str:
    return v.decode(errors="replace") if isinstance(v, bytes) else (str(v) if v else "")


# C0/C1 control characters (except tab and newline) in message data would be
# passed on to the terminal; they are shown as U+FFFD instead.
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")


def _clean(text: str) -> str:
    """Make text received from the broker safe to show in the log."""
    return escape(_CONTROL_CHARS.sub("�", text.replace("\r\n", "\n")))


def _text(v) -> str:
    return v.decode(errors="replace") if isinstance(v, bytes) else str(v)


def _body_preview(body: bytes) -> str:
    if not body:
        return "    [dim](empty body)[/]"
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        more = " …" if len(body) > 64 else ""
        return f"    [dim]binary:[/] {body[:64].hex(' ')}{more}"
    more = ""
    if len(text) > BODY_PREVIEW:
        more = f" [dim]… ({len(text) - BODY_PREVIEW} more characters)[/]"
    shown = _clean(text[:BODY_PREVIEW].rstrip())
    return textwrap.indent(shown, "    ", lambda _line: True) + more


_AMQP_PROPERTIES = (
    "content_type", "content_encoding", "delivery_mode", "priority", "message_id", "correlation_id",
    "reply_to", "expiration", "timestamp", "type", "user_id", "app_id",
)


def _amqp_properties(props) -> str:
    parts = []
    for name in _AMQP_PROPERTIES:
        value = getattr(props, name, None)
        if value is None or value == "":
            continue
        if name == "delivery_mode":
            parts.append({1: "transient", 2: "persistent"}.get(value, f"delivery_mode={value}"))
            continue
        if name == "timestamp":
            with contextlib.suppress(OverflowError, OSError, ValueError):
                value = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(value))
        parts.append(f"{name}={_text(value)}")
    if props.headers:
        parts.append("headers: " + ", ".join(f"{k}={_text(v)}" for k, v in props.headers.items()))
    return " · ".join(parts)


def describe_amqp_message(n: int, method, props, body: bytes) -> str:
    exchange = f"exchange '{_clean(method.exchange)}'" if method.exchange else "default exchange"
    key = _clean(method.routing_key or "") or "[dim](empty routing key)[/]"
    lines = [f"[b]#{n}[/] [cyan]{key}[/] [dim]· {exchange} · {len(body)} B[/]"]
    if method.redelivered:
        lines[0] += " [yellow]· redelivered[/]"
    meta = _amqp_properties(props)
    if meta:
        lines.append(f"    [dim]{_clean(meta)}[/]")
    lines.append(_body_preview(body))
    return "\n".join(lines)


def describe_mqtt_message(n: int, msg) -> str:
    head = f"[b]#{n}[/] [cyan]{_clean(msg.topic)}[/] [dim]· QoS {msg.qos} · {len(msg.payload)} B[/]"
    if msg.retain:
        head += " [yellow]· retained[/]"
    return head + "\n" + _body_preview(msg.payload)


def _broker_reply(e: Exception) -> str:
    """The broker's reason for closing a channel, e.g. "NOT_FOUND - no queue 'x' ..."."""
    return getattr(e, "reply_text", "") or str(e) or repr(e)


def _pika_reason(e: Exception) -> str:
    # Workflow failures wrap the actual exceptions; dig out the most useful one.
    inner = getattr(e, "exceptions", None)
    if inner:
        e = inner[-1]
    return str(e) or repr(e)


# --------------------------------------------------------------------------- #
# UI
# --------------------------------------------------------------------------- #
def field(label: str, widget, classes: str = "", field_id: str | None = None) -> Vertical:
    return Vertical(Label(label, classes="field-label"), widget, classes=f"field {classes}".strip(), id=field_id)


def card(title: str, card_id: str) -> Vertical:
    c = Vertical(classes="card", id=card_id)
    c.border_title = title
    return c


THEME = Theme(
    name="rmq-minimal",
    primary="#F97316",
    secondary="#64748B",
    accent="#F97316",
    foreground="#E2E8F0",
    background="#0E1116",
    surface="#151A21",
    panel="#1C222B",
    boost="#232A35",
    success="#22C55E",
    warning="#EAB308",
    error="#EF4444",
    dark=True,
)


class RabbitCheckApp(App):
    TITLE = "RabbitMQ Connection Check"
    CSS = """
    Screen { background: $background; }

    /* title bar */
    #titlebar { height: 1; padding: 0 2; background: $surface; margin-bottom: 1; }
    #title { width: 1fr; text-style: bold; }
    #title-sub { color: $text-muted; width: auto; margin-right: 2; }
    #status { width: auto; padding: 0 1; text-style: bold; }
    #status.idle    { background: $panel;   color: $text-muted; }
    #status.running { background: $warning 25%; color: $warning; }
    #status.ok      { background: $success 25%; color: $success; }
    #status.fail    { background: $error 25%;   color: $error; }
    #status.listening { background: $primary 25%; color: $primary; }
    #status.warn    { background: $warning 25%; color: $warning; }

    /* cards */
    #form { height: auto; max-height: 70%; padding: 0 2; scrollbar-size-vertical: 1; }
    .card {
        height: auto;
        border: round $panel;
        border-title-color: $text-muted;
        border-subtitle-color: $text-muted;
        padding: 0 1 1 1;
        margin-bottom: 1;
        background: $surface;
    }
    .card:focus-within { border: round $primary 60%; border-title-color: $primary; }
    .card:disabled { opacity: 55%; }
    .field:disabled { opacity: 55%; }
    .row { height: auto; }
    .field { height: auto; width: 1fr; margin-right: 2; }
    .field:last-of-type { margin-right: 0; }
    .field-label { color: $text-muted; padding-top: 1; }
    .field.protocol { width: 28; }
    .field.port { width: 10; }
    .field.timeout { width: 12; }
    .field.vhost { width: 18; }
    .field.mode { width: 28; }
    .field.limit { width: 14; }
    .field.check { width: auto; }
    .creds { height: auto; width: 1fr; }

    Input.-textual-compact, Select.-textual-compact > SelectCurrent {
        background: $panel;
        padding: 0 1;
    }
    Input.-textual-compact:focus, Select.-textual-compact:focus > SelectCurrent {
        background: $panel;
        background-tint: $primary 12%;
    }
    Input > .input--placeholder { color: $text-disabled; }
    Checkbox { background: transparent; padding: 0; }

    /* actions */
    #actions { height: auto; padding: 0 2; margin-bottom: 1; }
    #actions Button { margin-right: 2; padding: 0 2; }
    #subscribe, #clear { background: $panel; color: $text; }
    #subscribe:focus, #subscribe:hover, #clear:focus, #clear:hover {
        background: $panel;
        background-tint: $primary 12%;
        text-style: bold;
    }
    #shortcuts { color: $text-disabled; width: 1fr; content-align: right middle; }

    /* output */
    #log {
        height: 1fr;
        min-height: 6;
        margin: 0 2 1 2;
        padding: 0 1;
        border: round $panel;
        border-title-color: $text-muted;
        background: $surface;
        scrollbar-size-vertical: 1;
        scrollbar-background: $surface;
        scrollbar-background-hover: $surface;
        scrollbar-color: $panel;
    }
    #form { scrollbar-background: $background; scrollbar-color: $panel; }
    """
    BINDINGS = [
        Binding("ctrl+t", "test", "Test", priority=True),
        Binding("ctrl+s", "subscribe", "Subscribe", priority=True),
        Binding("ctrl+l", "clear_log", "Clear log", priority=True),
        # Not a priority binding, so an open Select dropdown still closes on escape first.
        Binding("escape", "interrupt", "Stop / Quit"),
    ]

    def __init__(self) -> None:
        super().__init__()
        self.initial = load_settings()
        self._scheme = self.initial.scheme
        self._cancel: threading.Event | None = None  # set while a check is running
        self._subscribing = False  # the running check is followed by a subscription
        self._subscription: Subscription | None = None  # set once it is receiving

    def compose(self) -> ComposeResult:
        d = self.initial
        with Horizontal(id="titlebar"):
            yield Label("◆ RabbitMQ Connection Check", id="title")
            yield Label("AMQP · MQTT", id="title-sub")
            yield Label("IDLE", id="status", classes="idle")

        with VerticalScroll(id="form"):
            with card("Server", "server_card"):
                with Horizontal(classes="row"):
                    yield field(
                        "Protocol",
                        Select(
                            [(f"{name:<6} {desc}", name) for name, (_port, desc) in PROTOCOLS.items()],
                            value=d.scheme,
                            allow_blank=False,
                            compact=True,
                            id="scheme",
                        ),
                        "protocol",
                    )
                    yield field("Host", Input(d.host, id="host", placeholder="rabbit.example.com", compact=True))
                    yield field("Port", Input(d.port, id="port", type="integer", compact=True), "port")
                    yield field("Vhost", Input(d.vhost, id="vhost", placeholder="/", compact=True), "vhost")
                    yield field(
                        "Timeout (s)",
                        Input(f"{d.timeout:g}", id="timeout", type="number", compact=True),
                        "timeout",
                    )

            with card("Authentication", "auth_card"):
                with Horizontal(classes="row"):
                    yield field(
                        "Method",
                        Select(
                            [("Username / Password", AUTH_PASSWORD), ("TLS client certificate", AUTH_TLS)],
                            value=d.auth_mode,
                            allow_blank=False,
                            compact=True,
                            id="auth_mode",
                        ),
                        "mode",
                    )
                    with Horizontal(classes="creds", id="pw_row"):
                        yield field("Username", Input(d.username, id="username", placeholder="guest", compact=True))
                        yield field("Password", Input(id="password", password=True, compact=True))
                    with Horizontal(classes="creds", id="cert_row"):
                        yield field(
                            "Client certificate",
                            Input(d.cert_file, id="cert_file", placeholder="/path/to/client.crt", compact=True),
                        )
                        yield field(
                            "Client key",
                            Input(d.key_file, id="key_file", placeholder="/path/to/client.key", compact=True),
                        )

            with card("TLS", "tls_card"):
                with Horizontal(classes="row"):
                    yield field(
                        "CA file",
                        Input(d.ca_file, id="ca_file", placeholder="empty = system CAs", compact=True),
                    )
                    yield field(
                        "Verification",
                        Checkbox("Verify server certificate", d.verify_tls, id="verify_tls", compact=True),
                        "check",
                    )

            with card("Subscribe (optional)", "sub_card"):
                with Horizontal(classes="row"):
                    yield field(
                        "Queue",
                        Input(d.queue, id="queue", placeholder="queue name", compact=True),
                        field_id="queue_field",
                    )
                    yield field("Topic pattern", Input(d.topic, id="topic", compact=True))
                    yield field(
                        "Max messages",
                        Input(str(d.max_messages), id="max_messages", type="integer", compact=True),
                        "limit",
                    )
                    yield field(
                        "Mode",
                        Checkbox("Peek (keep messages in queue)", d.peek, id="peek", compact=True),
                        "check",
                        field_id="peek_field",
                    )

        with Horizontal(id="actions"):
            yield Button("Test connection", id="test", variant="primary", compact=True)
            yield Button("Subscribe", id="subscribe", compact=True)
            yield Button("Clear", id="clear", compact=True)
            yield Label("ctrl+t test · ctrl+s subscribe · ctrl+l clear · esc stop", id="shortcuts")
        log = RichLog(id="log", markup=True, wrap=True)
        log.border_title = "Output"
        yield log

    def on_mount(self) -> None:
        self.register_theme(THEME)
        self.theme = THEME.name
        self.update_auth_visibility(self.initial.auth_mode)
        self.update_for_scheme(self.initial.scheme)
        if CONFIG_PATH.exists():
            self.log_line(f"[dim]Loaded last settings from {escape(CONFIG_PATH.name)}[/]")
        self.query_one("#host", Input).focus()

    def set_status(self, text: str, cls: str) -> None:
        status = self.query_one("#status", Label)
        status.update(text)
        status.set_classes(cls)

    def set_running(self, running: bool) -> None:
        for button_id in ("#test", "#subscribe"):
            self.query_one(button_id, Button).disabled = running

    def update_for_scheme(self, scheme) -> None:
        scheme = str(scheme)
        tls_card = self.query_one("#tls_card")
        tls_card.disabled = not scheme.endswith("s")
        tls_card.border_subtitle = "" if not tls_card.disabled else f"not used with {scheme}"
        # MQTT clients cannot read an existing queue: they subscribe to a topic
        # filter and the broker creates a queue just for that subscription.
        mqtt = scheme.startswith("mqtt")
        self.query_one("#queue_field").disabled = mqtt
        self.query_one("#peek_field").disabled = mqtt
        self.query_one("#topic", Input).placeholder = TOPIC_HINTS["MQTT" if mqtt else "AMQP"]
        self.query_one("#sub_card").border_subtitle = (
            "MQTT subscribes to the topic filter; queue and peek are AMQP only" if mqtt else ""
        )

    # ----- helpers -----
    def log_line(self, msg: str) -> None:
        self.query_one(RichLog).write(f"[dim]{time.strftime('%H:%M:%S')}[/] {msg}")

    def form_to_settings(self) -> Settings:
        def val(name: str) -> str:
            return self.query_one(f"#{name}", Input).value.strip()

        try:
            timeout = max(0.5, float(val("timeout") or 5))
        except ValueError:
            timeout = 5.0
        try:
            max_messages = max(1, int(val("max_messages") or DEFAULT_MAX_MESSAGES))
        except ValueError:
            max_messages = DEFAULT_MAX_MESSAGES
        return Settings(
            scheme=str(self.query_one("#scheme", Select).value),
            host=val("host"),
            port=val("port"),
            vhost=val("vhost"),
            auth_mode=str(self.query_one("#auth_mode", Select).value),
            username=val("username"),
            password=self.query_one("#password", Input).value,
            ca_file=val("ca_file"),
            cert_file=val("cert_file"),
            key_file=val("key_file"),
            verify_tls=self.query_one("#verify_tls", Checkbox).value,
            timeout=timeout,
            queue=val("queue"),
            topic=val("topic"),
            max_messages=max_messages,
            peek=self.query_one("#peek", Checkbox).value,
        )

    def update_auth_visibility(self, mode) -> None:
        self.query_one("#pw_row").display = mode == AUTH_PASSWORD
        self.query_one("#cert_row").display = mode == AUTH_TLS

    # ----- events -----
    @on(Select.Changed, "#scheme")
    def _scheme_changed(self, event: Select.Changed) -> None:
        self.update_for_scheme(event.value)
        if event.value in PROTOCOLS and event.value != self._scheme:
            self._scheme = event.value
            self.query_one("#port", Input).value = str(PROTOCOLS[event.value][0])

    @on(Select.Changed, "#auth_mode")
    def _auth_changed(self, event: Select.Changed) -> None:
        self.update_auth_visibility(event.value)

    @on(Button.Pressed, "#test")
    def _btn_test(self) -> None:
        self.action_test()

    @on(Button.Pressed, "#subscribe")
    def _btn_subscribe(self) -> None:
        self.action_subscribe()

    @on(Button.Pressed, "#clear")
    def _btn_clear(self) -> None:
        self.action_clear_log()

    @on(Input.Submitted)
    def _input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id in ("queue", "topic", "max_messages"):
            self.action_subscribe()
        else:
            self.action_test()

    # ----- actions -----
    def action_test(self) -> None:
        self.start_run(subscribe=False)

    def action_subscribe(self) -> None:
        self.start_run(subscribe=True)

    def start_run(self, subscribe: bool) -> None:
        p = self.form_to_settings()
        if not p.host:
            self.notify("Please enter a server host", severity="error")
            return
        if self._cancel is not None:
            return
        if subscribe and p.scheme.startswith("amqp") and not p.queue:
            self.notify("Please enter the queue to subscribe to", severity="error")
            self.query_one("#queue", Input).focus()
            return
        self.set_running(True)
        self.set_status("CONNECTING…" if subscribe else "TESTING…", "running")
        try:
            if save_settings(p):
                self.log_line(f"[dim]Settings saved to {escape(CONFIG_PATH.name)}[/]")
        except OSError as e:
            self.log_line(f"[yellow]Could not save settings: {escape(str(e))}[/]")
        target = f"{p.scheme}://{p.host}:{p.port}" + (f"/{p.vhost}" if p.vhost else "")
        self.log_line(f"[b]▸ {escape(target)}{' · subscribe' if subscribe else ''}[/]")
        self.run_check_worker(p, subscribe)

    def run_check_worker(self, p: Settings, subscribe: bool) -> None:
        # A plain daemon thread (instead of a Textual thread worker): blocking
        # socket/pika calls cannot be interrupted, so an interrupted check is
        # detached and left to run into its timeout without holding up app exit.
        cancel = threading.Event()
        self._cancel = cancel
        self._subscribing = subscribe
        self._subscription = None
        threading.Thread(target=self._check_thread, args=(p, cancel, subscribe), daemon=True).start()

    def _check_thread(self, p: Settings, cancel: threading.Event, subscribe: bool) -> None:
        def ui(fn, *args) -> None:
            if cancel.is_set() or not self.is_running:
                return  # interrupted: discard any late output of this run
            try:
                self.call_from_thread(fn, *args)
            except RuntimeError:
                pass  # app already shut down

        sub = None
        if subscribe:
            sub = Subscription(
                on_started=lambda: ui(self._listening, cancel, sub),
                on_message=lambda n: ui(self._message_count, cancel, sub, n),
            )
        start = time.monotonic()
        try:
            ok = run_check(p, lambda msg: ui(self.log_line, msg), cancel, sub)
        except CheckCancelled:
            return
        if sub is None:
            ui(self.log_line, f"[b {'green' if ok else 'red'}]{'SUCCESS' if ok else 'FAILED'}[/] (total {_elapsed(start)})")
            ui(self._check_finished, ok, cancel)
        else:
            ui(self._subscription_finished, ok, cancel, sub, _elapsed(start))

    def _check_finished(self, ok: bool, cancel: threading.Event) -> None:
        if cancel.is_set() or self._cancel is not cancel:
            return
        self._cancel = None
        self.set_running(False)
        self.set_status("CONNECTED" if ok else "FAILED", "ok" if ok else "fail")
        self.notify("Connection OK" if ok else "Connection failed", severity="information" if ok else "error")

    def _listening(self, cancel: threading.Event, sub: Subscription) -> None:
        if self._cancel is not cancel:
            return
        self._subscription = sub
        self.set_status("LISTENING · 0", "listening")

    def _message_count(self, cancel: threading.Event, sub: Subscription, n: int) -> None:
        if self._cancel is cancel and not sub.stop.is_set():
            self.set_status(f"LISTENING · {n}", "listening")

    def _subscription_finished(self, ok: bool, cancel: threading.Event, sub: Subscription, total: str) -> None:
        if cancel.is_set() or self._cancel is not cancel:
            return
        self._cancel = None
        self._subscription = None
        self.set_running(False)
        n = sub.received
        summary = f"{n} message{'' if n == 1 else 's'} received"
        if sub.skipped:
            summary += f", {sub.skipped} not matching the pattern"
        if not ok:
            got = f" {summary}," if sub.listening else ""
            self.log_line(f"[b red]FAILED[/]{got} (total {total})")
            self.set_status("FAILED", "fail")
            self.notify("Subscription failed" if sub.listening else "Connection failed", severity="error")
        elif n:
            self.log_line(f"[b green]DONE[/] {summary} (total {total})")
            self.set_status(f"{n} MESSAGE{'' if n == 1 else 'S'}", "ok")
            self.notify(summary)
        else:
            self.log_line(f"[b yellow]DONE[/] {summary} (total {total})")
            self.set_status("NO MESSAGES", "warn")
            self.notify(summary, severity="warning")

    def action_interrupt(self) -> None:
        """escape: end a subscription or stop a running check; quit if nothing is running."""
        if self._cancel is None:
            self.exit()
            return
        sub = self._subscription
        if sub is not None and not sub.stop.is_set():
            # Let the worker end the subscription itself, so it can hand any
            # held messages back to the queue. A second esc interrupts it.
            sub.stop.set()
            self.set_status("STOPPING…", "running")
            return
        cancel, self._cancel, self._subscription = self._cancel, None, None
        cancel.set()
        self.set_running(False)
        self.set_status("INTERRUPTED", "fail")
        what = "Subscription" if self._subscribing else "Check"
        self.log_line(f"[yellow]■ {what} interrupted[/] [dim](press esc again to quit)[/]")
        self.notify(f"{what} interrupted – press esc again to quit", severity="warning")

    def action_clear_log(self) -> None:
        self.query_one(RichLog).clear()


if __name__ == "__main__":
    RabbitCheckApp().run()
