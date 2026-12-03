"""The connection checks and subscriptions. They block, so the UI runs them in a worker thread."""

from __future__ import annotations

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
from collections.abc import Callable
from dataclasses import dataclass
from queue import Empty, SimpleQueue
from typing import Any

from rich.markup import escape

from .settings import AUTH_TLS, DEFAULT_TOPIC, PROTOCOLS, Settings

MAX_PREFETCH = 65535  # AMQP prefetch_count is a 16-bit value
BODY_PREVIEW = 1000  # characters of a message body shown in the log

# pika/paho log to the root logger; keep that output from corrupting the TUI.
for _name in ("pika", "paho"):
    _logger = logging.getLogger(_name)
    _logger.addHandler(logging.NullHandler())
    _logger.propagate = False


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
        log(f"[green]✔[/] TCP connected to {escape(t.host)} ({peer}):{t.port} in {elapsed(start)}")
        if ctx is None:
            return
        start = time.monotonic()
        try:
            with ctx.wrap_socket(sock, server_hostname=t.host) as tls:
                cipher = tls.cipher()
                log(
                    f"[green]✔[/] TLS handshake OK in {elapsed(start)}: {tls.version()}, {cipher[0] if cipher else '?'}"
                )
                cert = tls.getpeercert()
                if cert:
                    log(f"  server cert: {escape(_dn(cert.get('subject', ())))}")
                    log(f"  issuer:      {escape(_dn(cert.get('issuer', ())))}")
                    log(f"  valid until: {cert.get('notAfter')}")
                elif not p.verify_tls:
                    log("  [yellow]server certificate NOT verified (verification disabled)[/]")
        except ssl.SSLCertVerificationError as e:
            raise CheckError(f"TLS certificate verification failed: {e.verify_message} ({e.reason})") from None
        except (ssl.SSLError, OSError) as e:
            raise CheckError(f"TLS handshake failed: {e}") from None


def _dn(rdns: Any) -> str:
    """A certificate subject/issuer as returned by getpeercert(), as "CN=x, O=y"."""
    return ", ".join(f"{k}={v}" for rdn in rdns for k, v in rdn)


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

    creds: ExternalCredentials | PlainCredentials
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
        log(f"[green]✔[/] AMQP connection open to vhost '{escape(t.vhost or '/')}' in {elapsed(start)}")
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
    log(f"  queue '{_clean(queue)}': {info.message_count} message(s) ready, {info.consumer_count} other consumer(s)")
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
    log(f"■ {escape(reason or 'Stopped')}")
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
        log(f"[green]✔[/] MQTT CONNACK accepted in {elapsed(start)}")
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


def elapsed(start: float) -> str:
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
    "content_type",
    "content_encoding",
    "delivery_mode",
    "priority",
    "message_id",
    "correlation_id",
    "reply_to",
    "expiration",
    "timestamp",
    "type",
    "user_id",
    "app_id",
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
