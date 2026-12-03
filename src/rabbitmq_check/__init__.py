"""A terminal UI to check connections to a RabbitMQ broker via AMQP 0-9-1 or MQTT.

It tests the TCP connection, the TLS handshake, the login and vhost access,
and optionally subscribes to show incoming messages.
"""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("rabbitmq-check")
except PackageNotFoundError:  # pragma: no cover - running from a source tree
    __version__ = "0.0.0"
