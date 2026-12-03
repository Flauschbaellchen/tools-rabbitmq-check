from __future__ import annotations

from pathlib import Path

import pytest

from rabbitmq_check import settings
from rabbitmq_check.settings import (
    AUTH_PASSWORD,
    AUTH_TLS,
    DEFAULT_MAX_MESSAGES,
    Settings,
    config_path,
    load_settings,
    save_settings,
)


def test_config_path_in_project_dir(tmp_path: Path) -> None:
    assert config_path() == tmp_path / "project" / ".config"


def test_project_dir_is_the_checkout() -> None:
    # PROJECT_DIR itself is patched for every test; check how it is derived.
    project = Path(settings.__file__).resolve().parents[2]
    assert (project / "pyproject.toml").is_file()
    assert (project / "src" / "rabbitmq_check").is_dir()


def test_config_path_without_project_follows_xdg(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(settings, "PROJECT_DIR", tmp_path / "site-packages")
    assert config_path() == tmp_path / "xdg" / "rabbitmq-check" / "settings.ini"


def test_config_path_defaults_to_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(settings, "PROJECT_DIR", tmp_path / "site-packages")
    monkeypatch.delenv("XDG_CONFIG_HOME")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert config_path() == tmp_path / ".config" / "rabbitmq-check" / "settings.ini"


def test_missing_file_gives_defaults(tmp_path: Path) -> None:
    assert load_settings(tmp_path / "nope.ini") == Settings()


def test_round_trip_without_password(tmp_path: Path) -> None:
    path = tmp_path / "sub" / "settings.ini"
    s = Settings(
        scheme="mqtts",
        host="rabbit.example.com",
        port="8883",
        vhost="prod",
        auth_mode=AUTH_TLS,
        username="alice",
        password="secret",
        cert_file="~/c.crt",
        verify_tls=False,
        timeout=2.5,
        queue="q",
        topic="a/#",
        max_messages=7,
        peek=False,
    )
    assert save_settings(s, path) is True
    assert "secret" not in path.read_text()
    loaded = load_settings(path)
    assert loaded.password == ""
    loaded.password = "secret"
    assert loaded == s


def test_save_reports_unchanged(tmp_path: Path) -> None:
    path = tmp_path / "settings.ini"
    assert save_settings(Settings(host="a"), path) is True
    assert save_settings(Settings(host="a", password="ignored"), path) is False
    assert save_settings(Settings(host="b"), path) is True


def test_default_path_is_used(tmp_path: Path) -> None:
    save_settings(Settings(host="xdg-host"))
    assert config_path().exists()
    assert load_settings().host == "xdg-host"


def test_invalid_values_fall_back(tmp_path: Path) -> None:
    path = tmp_path / "settings.ini"
    path.write_text(
        "[connection]\n"
        "scheme = gopher\n"
        "auth_mode = magic\n"
        "timeout = soon\n"
        "max_messages = 0\n"
        "verify_tls = maybe\n"
        "host = kept\n"
        "password = never-read\n"
    )
    s = load_settings(path)
    assert s.scheme == Settings.scheme
    assert s.auth_mode == AUTH_PASSWORD
    assert s.timeout == Settings.timeout
    assert s.max_messages == DEFAULT_MAX_MESSAGES
    assert s.verify_tls is True
    assert s.host == "kept"
    assert s.password == ""


@pytest.mark.parametrize("content", ["not an ini file", "[other]\nhost = x\n"])
def test_unusable_file_gives_defaults(tmp_path: Path, content: str) -> None:
    path = tmp_path / "settings.ini"
    path.write_text(content)
    assert load_settings(path) == Settings()


def test_save_overwrites_broken_file(tmp_path: Path) -> None:
    path = tmp_path / "settings.ini"
    path.write_text("garbage without section")
    assert save_settings(Settings(host="h"), path) is True
    assert load_settings(path).host == "h"
