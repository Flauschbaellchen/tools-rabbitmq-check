#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "textual>=8.2",
#     "pika>=1.4",
#     "paho-mqtt>=2.1",
# ]
# ///
"""RabbitMQ connection checker for AMQP 0-9-1 and MQTT, as a Textual TUI.

Run:  uv run main.py      (or: pip install -r requirements.txt && python main.py)

Protocols (port is preset when the protocol is chosen):
    amqp  5672  AMQP (plain)      amqps 5671  AMQP over TLS
    mqtt  1883  MQTT (plain)      mqtts 8883  MQTT over TLS

The last used inputs (everything except the password) are kept in
.config next to this script and prefilled on startup.
"""
from __future__ import annotations

import configparser
import logging
import os
import socket
import ssl
import threading
import time
from dataclasses import asdict, dataclass, fields
from pathlib import Path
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
        try:
            if f.name == "verify_tls":
                value = sec.getboolean(f.name)
            elif f.name == "timeout":
                value = float(sec[f.name])
            else:
                value = sec[f.name]
        except ValueError:
            continue
        setattr(s, f.name, value)
    if s.scheme not in PROTOCOLS:
        s.scheme = Settings.scheme
    if s.auth_mode not in (AUTH_PASSWORD, AUTH_TLS):
        s.auth_mode = AUTH_PASSWORD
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
        log(f"[green]✔[/] TCP connected to {escape(t.host)} ({peer}):{t.port} in {_ms(start)}")
        if ctx is None:
            return
        start = time.monotonic()
        try:
            with ctx.wrap_socket(sock, server_hostname=t.host) as tls:
                log(f"[green]✔[/] TLS handshake OK in {_ms(start)}: {tls.version()}, {tls.cipher()[0]}")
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


def check_amqp(t: Target, p: Settings, ctx: ssl.SSLContext | None, log: Callable[[str], None]) -> None:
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
        conn = pika.BlockingConnection(params)
    except pika.exceptions.ProbableAuthenticationError as e:
        raise CheckError(f"Authentication failed: {_pika_reason(e)}") from None
    except pika.exceptions.ProbableAccessDeniedError as e:
        raise CheckError(f"Access denied to vhost '{t.vhost or '/'}': {_pika_reason(e)}") from None
    except pika.exceptions.AMQPError as e:
        raise CheckError(f"AMQP connection failed: {type(e).__name__}: {_pika_reason(e)}") from None
    try:
        log(f"[green]✔[/] AMQP connection open to vhost '{escape(t.vhost or '/')}' in {_ms(start)}")
        props = getattr(conn._impl, "server_properties", None) or {}
        info = {k: _decode(props.get(k)) for k in ("product", "version", "cluster_name", "platform")}
        info = {k: v for k, v in info.items() if v}
        if info:
            log("  server: " + escape(", ".join(f"{k}={v}" for k, v in info.items())))
        ch = conn.channel()
        log(f"[green]✔[/] channel {ch.channel_number} opened")
        ch.close()
    finally:
        conn.close()


def check_mqtt(
    t: Target,
    p: Settings,
    ctx: ssl.SSLContext | None,
    log: Callable[[str], None],
    cancel: threading.Event | None = None,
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
    done = threading.Event()

    def on_connect(_c, _u, _flags, reason_code, _props):
        result["rc"] = reason_code
        done.set()

    def on_disconnect(_c, _u, _flags, reason_code, _props):
        result.setdefault("rc", reason_code)
        done.set()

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
        log(f"[green]✔[/] MQTT CONNACK accepted in {_ms(start)}")
    finally:
        client.disconnect()
        client.loop_stop()


def run_check(p: Settings, log: Callable[[str], None], cancel: threading.Event | None = None) -> bool:
    """Run all checks. Raises CheckCancelled if `cancel` gets set in between steps."""
    try:
        t = make_target(p)
        if p.auth_mode == AUTH_TLS and not t.tls:
            raise CheckError(f"TLS client certificate auth needs a TLS protocol ({t.scheme}s)")
        log(
            f"[b]{t.protocol}[/] → {escape(t.host)}:{t.port}"
            f"{' (TLS)' if t.tls else ''}"
            f"{f', vhost {escape(t.vhost)!r}' if t.vhost else ''}"
        )
        ctx = build_ssl_context(p) if t.tls else None
        check_transport(t, p, ctx, log)
        _raise_if_cancelled(cancel)
        if t.protocol == "AMQP":
            check_amqp(t, p, ctx, log)
        else:
            check_mqtt(t, p, ctx, log, cancel)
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


def _ms(start: float) -> str:
    return f"{(time.monotonic() - start) * 1000:.0f} ms"


def _decode(v) -> str:
    return v.decode(errors="replace") if isinstance(v, bytes) else (str(v) if v else "")


def _pika_reason(e: Exception) -> str:
    # Workflow failures wrap the actual exceptions; dig out the most useful one.
    inner = getattr(e, "exceptions", None)
    if inner:
        e = inner[-1]
    return str(e) or repr(e)


# --------------------------------------------------------------------------- #
# UI
# --------------------------------------------------------------------------- #
def field(label: str, widget, classes: str = "") -> Vertical:
    return Vertical(Label(label, classes="field-label"), widget, classes=f"field {classes}".strip())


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
    .row { height: auto; }
    .field { height: auto; width: 1fr; margin-right: 2; }
    .field:last-of-type { margin-right: 0; }
    .field-label { color: $text-muted; padding-top: 1; }
    .field.protocol { width: 28; }
    .field.port { width: 10; }
    .field.timeout { width: 12; }
    .field.vhost { width: 18; }
    .field.mode { width: 28; }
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
    #clear { background: $panel; color: $text; }
    #clear:focus, #clear:hover { background: $panel; background-tint: $primary 12%; text-style: bold; }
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
        Binding("ctrl+l", "clear_log", "Clear log", priority=True),
        # Not a priority binding, so an open Select dropdown still closes on escape first.
        Binding("escape", "interrupt", "Stop / Quit"),
    ]

    def __init__(self) -> None:
        super().__init__()
        self.initial = load_settings()
        self._scheme = self.initial.scheme
        self._cancel: threading.Event | None = None  # set while a check is running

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

        with Horizontal(id="actions"):
            yield Button("Test connection", id="test", variant="primary", compact=True)
            yield Button("Clear", id="clear", compact=True)
            yield Label("ctrl+t test · ctrl+l clear · esc stop/quit", id="shortcuts")
        log = RichLog(id="log", markup=True, wrap=True)
        log.border_title = "Output"
        yield log

    def on_mount(self) -> None:
        self.register_theme(THEME)
        self.theme = THEME.name
        self.update_auth_visibility(self.initial.auth_mode)
        self.update_tls_card(self.initial.scheme)
        if CONFIG_PATH.exists():
            self.log_line(f"[dim]Loaded last settings from {escape(CONFIG_PATH.name)}[/]")
        self.query_one("#host", Input).focus()

    def set_status(self, text: str, cls: str) -> None:
        status = self.query_one("#status", Label)
        status.update(text)
        status.set_classes(cls)

    def update_tls_card(self, scheme) -> None:
        tls_card = self.query_one("#tls_card")
        tls_card.disabled = not str(scheme).endswith("s")
        tls_card.border_subtitle = "" if not tls_card.disabled else f"not used with {scheme}"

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
        )

    def update_auth_visibility(self, mode) -> None:
        self.query_one("#pw_row").display = mode == AUTH_PASSWORD
        self.query_one("#cert_row").display = mode == AUTH_TLS

    # ----- events -----
    @on(Select.Changed, "#scheme")
    def _scheme_changed(self, event: Select.Changed) -> None:
        self.update_tls_card(event.value)
        if event.value in PROTOCOLS and event.value != self._scheme:
            self._scheme = event.value
            self.query_one("#port", Input).value = str(PROTOCOLS[event.value][0])

    @on(Select.Changed, "#auth_mode")
    def _auth_changed(self, event: Select.Changed) -> None:
        self.update_auth_visibility(event.value)

    @on(Button.Pressed, "#test")
    def _btn_test(self) -> None:
        self.action_test()

    @on(Button.Pressed, "#clear")
    def _btn_clear(self) -> None:
        self.action_clear_log()

    @on(Input.Submitted)
    def _input_submitted(self) -> None:
        self.action_test()

    # ----- actions -----
    def action_test(self) -> None:
        p = self.form_to_settings()
        if not p.host:
            self.notify("Please enter a server host", severity="error")
            return
        if self._cancel is not None:
            return
        self.query_one("#test", Button).disabled = True
        self.set_status("TESTING…", "running")
        try:
            if save_settings(p):
                self.log_line(f"[dim]Settings saved to {escape(CONFIG_PATH.name)}[/]")
        except OSError as e:
            self.log_line(f"[yellow]Could not save settings: {escape(str(e))}[/]")
        target = f"{p.scheme}://{p.host}:{p.port}" + (f"/{p.vhost}" if p.vhost else "")
        self.log_line(f"[b]▸ {escape(target)}[/]")
        self.run_check_worker(p)

    def run_check_worker(self, p: Settings) -> None:
        # A plain daemon thread (instead of a Textual thread worker): blocking
        # socket/pika calls cannot be interrupted, so an interrupted check is
        # detached and left to run into its timeout without holding up app exit.
        cancel = threading.Event()
        self._cancel = cancel
        threading.Thread(target=self._check_thread, args=(p, cancel), daemon=True).start()

    def _check_thread(self, p: Settings, cancel: threading.Event) -> None:
        def ui(fn, *args) -> None:
            if cancel.is_set() or not self.is_running:
                return  # interrupted: discard any late output of this run
            try:
                self.call_from_thread(fn, *args)
            except RuntimeError:
                pass  # app already shut down

        start = time.monotonic()
        try:
            ok = run_check(p, lambda msg: ui(self.log_line, msg))
        except CheckCancelled:
            return
        ui(self.log_line, f"[b {'green' if ok else 'red'}]{'SUCCESS' if ok else 'FAILED'}[/] (total {_ms(start)})")
        ui(self._check_finished, ok, cancel)

    def _check_finished(self, ok: bool, cancel: threading.Event) -> None:
        if cancel.is_set() or self._cancel is not cancel:
            return
        self._cancel = None
        self.query_one("#test", Button).disabled = False
        self.set_status("CONNECTED" if ok else "FAILED", "ok" if ok else "fail")
        self.notify("Connection OK" if ok else "Connection failed", severity="information" if ok else "error")

    def action_interrupt(self) -> None:
        """escape: stop a running check; quit if nothing is running."""
        cancel, self._cancel = self._cancel, None
        if cancel is None:
            self.exit()
            return
        cancel.set()
        self.query_one("#test", Button).disabled = False
        self.set_status("INTERRUPTED", "fail")
        self.log_line("[yellow]■ Check interrupted[/] [dim](press esc again to quit)[/]")
        self.notify("Check interrupted – press esc again to quit", severity="warning")

    def action_clear_log(self) -> None:
        self.query_one(RichLog).clear()


if __name__ == "__main__":
    RabbitCheckApp().run()
