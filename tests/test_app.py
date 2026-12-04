from __future__ import annotations

from pathlib import Path

import pytest
from textual.geometry import Offset
from textual.selection import Selection
from textual.widgets import Checkbox, Input, Label, RichLog, Select

from rabbitmq_check import app as app_module
from rabbitmq_check.app import RabbitCheckApp, SelectableRichLog
from rabbitmq_check.settings import AUTH_TLS, Settings, load_settings, save_settings


def log_text(app: RabbitCheckApp) -> str:
    return "\n".join(line.text for line in app.query_one(RichLog).lines)


def status(app: RabbitCheckApp) -> str:
    return str(app.query_one("#status", Label).render())


async def wait_for_status(pilot, app: RabbitCheckApp, *expected: str, attempts: int = 100) -> str:
    for _ in range(attempts):
        if status(app) in expected:
            return status(app)
        await pilot.pause(0.05)
    raise AssertionError(f"status stayed {status(app)!r}, expected one of {expected}")


async def test_prefills_saved_settings(tmp_path: Path) -> None:
    config = tmp_path / "settings.ini"
    save_settings(Settings(scheme="mqtts", host="saved-host", port="8883", auth_mode=AUTH_TLS), config)
    app = RabbitCheckApp(config)
    async with app.run_test():
        assert app.query_one("#host", Input).value == "saved-host"
        assert app.query_one("#scheme", Select).value == "mqtts"
        assert not app.query_one("#pw_row").display
        assert app.query_one("#cert_row").display
        assert app.query_one("#queue_field").disabled
        assert not app.query_one("#tls_card").disabled
        assert "Loaded last settings" in log_text(app)


async def test_scheme_change_sets_port_and_cards() -> None:
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        assert app.query_one("#tls_card").disabled
        app.query_one("#scheme", Select).value = "mqtts"
        await pilot.pause()
        assert app.query_one("#port", Input).value == "8883"
        assert not app.query_one("#tls_card").disabled
        assert app.query_one("#peek_field").disabled
        app.query_one("#auth_mode", Select).value = AUTH_TLS
        await pilot.pause()
        assert app.query_one("#cert_row").display


async def test_form_to_settings_sanitises_numbers() -> None:
    app = RabbitCheckApp()
    async with app.run_test():
        app.query_one("#timeout", Input).value = "0.1"
        app.query_one("#max_messages", Input).value = "0"
        app.query_one("#password", Input).value = " pw "
        app.query_one("#peek", Checkbox).value = False
        p = app.form_to_settings()
        assert p.timeout == 0.5
        assert p.max_messages == 1
        assert p.password == " pw "
        assert p.peek is False
        app.query_one("#timeout", Input).value = "-"
        app.query_one("#max_messages", Input).value = "-"
        p = app.form_to_settings()
        assert p.timeout == 5.0
        assert p.max_messages == 100


async def test_requires_host_and_queue() -> None:
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        app.query_one("#host", Input).value = ""
        await pilot.press("ctrl+t")
        assert status(app) == "IDLE"
        app.query_one("#host", Input).value = "localhost"
        await pilot.press("ctrl+s")
        assert status(app) == "IDLE"
        assert app.focused is app.query_one("#queue", Input)


async def test_failed_check_is_reported_and_settings_saved(closed_port: int) -> None:
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        app.query_one("#host", Input).value = "127.0.0.1"
        app.query_one("#port", Input).value = str(closed_port)
        await pilot.click("#test")
        assert await wait_for_status(pilot, app, "FAILED") == "FAILED"
        text = log_text(app)
        assert "Settings saved" in text
        assert "TCP connect" in text
        assert "FAILED" in text
        await pilot.press("ctrl+l")
        assert log_text(app) == ""
    assert load_settings().port == str(closed_port)


async def test_successful_check(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "run_check", lambda *_a: True)
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        await pilot.press("ctrl+t")
        assert await wait_for_status(pilot, app, "CONNECTED") == "CONNECTED"
        assert "SUCCESS" in log_text(app)


def fake_subscription(messages: int, ok: bool = True, skipped: int = 0):
    """A run_check stand-in that receives `messages` and waits for stop."""

    def run(_p, log, cancel, sub):
        sub.started()
        for _ in range(messages):
            sub.count_message()
        sub.skipped = skipped
        while not (sub.stop.is_set() or cancel.is_set()):
            sub.stop.wait(0.01)
        log("stopped")
        return ok

    return run


@pytest.mark.parametrize(
    ("messages", "ok", "expected_status", "expected_log"),
    [
        (2, True, "2 MESSAGES", "2 messages received, 1 not matching"),
        (1, True, "1 MESSAGE", "1 message received"),
        (0, True, "NO MESSAGES", "0 messages received"),
        (1, False, "FAILED", "FAILED"),
    ],
)
async def test_subscription_lifecycle(
    monkeypatch: pytest.MonkeyPatch, messages: int, ok: bool, expected_status: str, expected_log: str
) -> None:
    monkeypatch.setattr(app_module, "run_check", fake_subscription(messages, ok, skipped=1 if messages == 2 else 0))
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        app.query_one("#queue", Input).value = "q"
        app.query_one("#queue", Input).focus()
        await pilot.press("enter")
        await wait_for_status(pilot, app, f"LISTENING · {messages}")
        await pilot.press("escape")
        assert await wait_for_status(pilot, app, expected_status) == expected_status
        assert expected_log in log_text(app)


async def test_escape_interrupts_then_quits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "run_check", fake_subscription(0))
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        app.query_one("#queue", Input).value = "q"
        await pilot.click("#subscribe")
        await wait_for_status(pilot, app, "LISTENING · 0")
        await pilot.press("escape")  # stop the subscription gracefully ...
        await pilot.press("escape")  # ... or interrupt it right away
        assert status(app) in ("INTERRUPTED", "NO MESSAGES")
        await pilot.press("escape")
        await pilot.pause()
    assert app.return_code == 0


async def test_interrupt_running_check(monkeypatch: pytest.MonkeyPatch) -> None:
    def hang(_p, _log, cancel, _sub):
        cancel.wait(5)
        raise app_module.CheckCancelled

    monkeypatch.setattr(app_module, "run_check", hang)
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        await pilot.press("ctrl+t")
        assert status(app) == "TESTING…"
        await pilot.press("ctrl+t")  # ignored while running
        await pilot.press("escape")
        assert status(app) == "INTERRUPTED"
        assert "Check interrupted" in log_text(app)


async def test_unwritable_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "run_check", lambda *_a: True)
    blocker = tmp_path / "file"
    blocker.write_text("")
    app = RabbitCheckApp(blocker / "settings.ini")
    async with app.run_test() as pilot:
        await pilot.press("ctrl+t")
        await wait_for_status(pilot, app, "CONNECTED")
        assert "Could not save settings" in log_text(app)


def test_main_runs_app(monkeypatch: pytest.MonkeyPatch) -> None:
    ran = []
    monkeypatch.setattr(RabbitCheckApp, "run", lambda self: ran.append(self))
    app_module.main()
    assert len(ran) == 1


async def test_log_selection_copies_plain_text() -> None:
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        log = app.query_one(SelectableRichLog)
        log.write("[green]OK[/] connected")
        log.write("[bold red]FAIL[/] nope")
        await pilot.pause()
        result = log.get_selection(Selection(None, None))
        assert result is not None
        text, ending = result
        assert text.splitlines()[-2:] == ["OK connected", "FAIL nope"]
        assert "[" not in text
        assert "\x1b" not in text
        assert ending == "\n"
        # Lines carry offset metadata, which lets the mouse select them.
        strip = log.render_line(0)
        assert any(seg.style and seg.style.meta.get("offset") for seg in strip)
        # The on-screen line still has its colour.
        assert any(seg.style and seg.style.color for seg in log.render_line(len(log.lines) - 2))


async def test_log_selection_is_highlighted() -> None:
    app = RabbitCheckApp()
    async with app.run_test() as pilot:
        log = app.query_one(SelectableRichLog)
        log.write("[green]OK[/] connected")
        await pilot.pause()
        y = len(log.lines) - 1
        before = log.render_line(y)
        app.screen.selections = {log: Selection(Offset(0, y), Offset(2, y))}
        await pilot.pause()
        highlighted = log.render_line(y)
        assert highlighted.text == before.text
        assert list(highlighted) != list(before)
        # The selected "OK" keeps its own (green) text colour, readable on the tint.
        ok = next(seg for seg in highlighted if seg.text.startswith("OK"))
        assert ok.style is not None
        ok_before = next(seg for seg in before if seg.text.startswith("OK"))
        assert ok_before.style is not None
        assert ok.style.color == ok_before.style.color
        assert ok.style.color != ok.style.bgcolor
        app.screen.selections = {log: Selection(None, None)}
        await pilot.pause()
        copied = app.screen.get_selected_text()
        assert copied is not None
        assert copied.splitlines()[-1] == "OK connected"
