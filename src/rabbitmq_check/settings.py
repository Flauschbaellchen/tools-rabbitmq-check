"""Connection settings, and the file they are kept in between runs.

Everything except the password is saved, to ``.config`` in the project
directory, and prefilled on the next start. See `config_path`.
"""

from __future__ import annotations

import configparser
import os
from dataclasses import asdict, dataclass, fields
from pathlib import Path

CONFIG_SECTION = "connection"
# The source checkout (src/rabbitmq_check/settings.py -> the directory above src/).
PROJECT_DIR = Path(__file__).resolve().parents[2]
NOT_SAVED = {"password"}  # confidential - never written to the config file
# An auth mode name, not a password.
AUTH_PASSWORD = "password"  # noqa: S105  # nosec B105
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


def config_path() -> Path:
    """Where the settings are saved.

    ``.config`` in the project directory when running from the source tree,
    which includes an editable install. A regular install has no project
    directory, so it uses ``$XDG_CONFIG_HOME/rabbitmq-check/settings.ini``.
    """
    if (PROJECT_DIR / "pyproject.toml").is_file():
        return PROJECT_DIR / ".config"
    base = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    return Path(base) / "rabbitmq-check" / "settings.ini"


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


def load_settings(path: Path | None = None) -> Settings:
    """Read the last used settings; fall back to defaults for anything missing/invalid."""
    path = path or config_path()
    s = Settings()
    cp = configparser.ConfigParser(interpolation=None)
    try:
        cp.read(path, encoding="utf-8")
    except configparser.Error:
        return s
    if not cp.has_section(CONFIG_SECTION):
        return s
    sec = cp[CONFIG_SECTION]
    for f in fields(Settings):
        if f.name in NOT_SAVED or f.name not in sec:
            continue
        default = getattr(Settings, f.name)
        value: object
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


def save_settings(s: Settings, path: Path | None = None) -> bool:
    """Write non-confidential settings; returns True if the file was changed."""
    path = path or config_path()
    values = {k: str(v) for k, v in asdict(s).items() if k not in NOT_SAVED}
    values["timeout"] = f"{s.timeout:g}"
    cp = configparser.ConfigParser(interpolation=None)
    try:
        cp.read(path, encoding="utf-8")
    except configparser.Error:
        cp = configparser.ConfigParser(interpolation=None)
    if cp.has_section(CONFIG_SECTION) and dict(cp[CONFIG_SECTION]) == values:
        return False
    out = configparser.ConfigParser(interpolation=None)
    out[CONFIG_SECTION] = values
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("# Last used settings of rabbitmq-check (password is never stored)\n")
        out.write(fh)
    return True
