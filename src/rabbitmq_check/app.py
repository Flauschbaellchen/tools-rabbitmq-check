"""The Textual UI."""

from __future__ import annotations

import contextlib
import threading
import time
from pathlib import Path
from typing import ClassVar

from rich.markup import escape
from rich.segment import Segment
from rich.style import Style as RichStyle
from textual import on
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.selection import Selection
from textual.strip import Strip
from textual.theme import Theme
from textual.widgets import Button, Checkbox, Input, Label, RichLog, Select

from .checks import CheckCancelled, Subscription, elapsed, run_check
from .settings import (
    AUTH_PASSWORD,
    AUTH_TLS,
    DEFAULT_MAX_MESSAGES,
    PROTOCOLS,
    Settings,
    config_path,
    load_settings,
    save_settings,
)

TOPIC_HINTS = {
    "AMQP": "# = all, e.g. orders.*.eu",
    "MQTT": "# = all, e.g. sensors/+/temp",
}


def field(label: str, widget, classes: str = "", field_id: str | None = None) -> Vertical:
    return Vertical(Label(label, classes="field-label"), widget, classes=f"field {classes}".strip(), id=field_id)


class SelectableRichLog(RichLog):
    """A RichLog whose text can be mouse-selected and copied (ctrl+c) as plain text.

    Textual's RichLog does not support selection; this adds the hooks Textual's
    plain Log uses, on top of RichLog's already-coloured lines.
    """

    def render_line(self, y: int) -> Strip:
        scroll_x, scroll_y = self.scroll_offset
        line_y = scroll_y + y
        width = self.scrollable_content_region.width
        strip = self._render_line(line_y, scroll_x, width)
        selection = self.text_selection
        if selection is not None and line_y < len(self.lines):
            span = selection.get_span(line_y)
            if span is not None:
                start, end = span
                text_len = len(self.lines[line_y].text.rstrip())
                end = text_len if end == -1 else min(end, text_len)
                start = min(max(start - scroll_x, 0), strip.cell_length)
                end = min(max(end - scroll_x, 0), strip.cell_length)
                if end > start:
                    # Only tint the background: the theme's selection colour
                    # would otherwise also replace (and hide) the text colours.
                    bgcolor = self.screen.get_component_rich_style("screen--selection").bgcolor
                    style = RichStyle(bgcolor=bgcolor) if bgcolor else RichStyle(reverse=True)
                    before, selected, after = strip.divide([start, end, strip.cell_length])
                    selected = Strip(Segment.apply_style(selected, post_style=style), selected.cell_length)
                    strip = Strip.join([before, selected, after])
        return strip.apply_style(self.rich_style).apply_offsets(scroll_x, line_y)

    def get_selection(self, selection: Selection) -> tuple[str, str] | None:
        # Strip.text is the raw characters only: no colours, markup or escape codes.
        text = "\n".join(line.text.rstrip() for line in self.lines)
        return selection.extract(text), "\n"

    def selection_updated(self, selection: Selection | None) -> None:
        self._line_cache.clear()
        self.refresh()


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
    BINDINGS: ClassVar = [
        Binding("ctrl+t", "test", "Test", priority=True),
        Binding("ctrl+s", "subscribe", "Subscribe", priority=True),
        Binding("ctrl+l", "clear_log", "Clear log", priority=True),
        # Not a priority binding, so an open Select dropdown still closes on escape first.
        Binding("escape", "interrupt", "Stop / Quit"),
    ]

    def __init__(self, config: Path | None = None) -> None:
        super().__init__()
        self.config = config or config_path()
        self.initial = load_settings(self.config)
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
            with card("Server", "server_card"), Horizontal(classes="row"):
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

            with card("Authentication", "auth_card"), Horizontal(classes="row"):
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

            with card("TLS", "tls_card"), Horizontal(classes="row"):
                yield field(
                    "CA file",
                    Input(d.ca_file, id="ca_file", placeholder="empty = system CAs", compact=True),
                )
                yield field(
                    "Verification",
                    Checkbox("Verify server certificate", d.verify_tls, id="verify_tls", compact=True),
                    "check",
                )

            with card("Subscribe (optional)", "sub_card"), Horizontal(classes="row"):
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
        log = SelectableRichLog(id="log", markup=True, wrap=True)
        log.border_title = "Output"
        yield log

    def on_mount(self) -> None:
        self.register_theme(THEME)
        self.theme = THEME.name
        self.update_auth_visibility(self.initial.auth_mode)
        self.update_for_scheme(self.initial.scheme)
        if self.config.exists():
            self.log_line(f"[dim]Loaded last settings from {escape(str(self.config))}[/]")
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
            if save_settings(p, self.config):
                self.log_line(f"[dim]Settings saved to {escape(str(self.config))}[/]")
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
            with contextlib.suppress(RuntimeError):  # app already shut down
                self.call_from_thread(fn, *args)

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
            ui(
                self.log_line,
                f"[b {'green' if ok else 'red'}]{'SUCCESS' if ok else 'FAILED'}[/] (total {elapsed(start)})",
            )
            ui(self._check_finished, ok, cancel)
        else:
            ui(self._subscription_finished, ok, cancel, sub, elapsed(start))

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
        self.notify(f"{what} interrupted - press esc again to quit", severity="warning")

    def action_clear_log(self) -> None:
        self.query_one(RichLog).clear()


def main() -> None:
    RabbitCheckApp().run()
