"""End-to-end checks against a real RabbitMQ broker.

Skipped unless RABBITMQ_CHECK_TEST_PORT is set; see the README for a broker in Docker.
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Iterator

import paho.mqtt.client as mqtt
import pika
import pytest
from paho.mqtt.enums import CallbackAPIVersion

from rabbitmq_check.checks import CheckCancelled, Subscription, run_check
from rabbitmq_check.settings import Settings

from .conftest import Broker

pytestmark = pytest.mark.integration


def settings(broker: Broker, **kw: object) -> Settings:
    values: dict = {
        "scheme": "amqp",
        "host": broker.host,
        "port": str(broker.amqp_port),
        "username": broker.username,
        "password": broker.password,
        "timeout": 3.0,
    }
    values.update(kw)
    return Settings(**values)


@pytest.fixture
def queue(broker: Broker) -> Iterator[tuple[str, pika.Connection]]:
    """A fresh durable queue with five messages; yields its name and an admin connection."""
    params = pika.ConnectionParameters(
        broker.host, broker.amqp_port, credentials=pika.PlainCredentials(broker.username, broker.password)
    )
    conn = pika.Connection(params)
    ch = conn.channel()
    name = f"rmq-check-test-{uuid.uuid4().hex[:8]}"
    ch.queue_declare(name, durable=True)
    for i in range(5):
        ch.basic_publish("", name, f"msg{i}".encode())
    yield name, conn
    ch.queue_delete(name)
    conn.close()


def ready(conn: pika.Connection, name: str) -> int:
    ch = conn.channel()
    try:
        count = ch.queue_declare(name, passive=True).method.message_count
        assert count is not None
        return count
    finally:
        ch.close()


def subscribe(p: Settings, log: list[str], stop_after: float | None = None) -> tuple[bool, Subscription]:
    sub = Subscription()
    if stop_after is not None:
        threading.Timer(stop_after, sub.stop.set).start()
    return run_check(p, log.append, sub=sub), sub


def test_amqp_connect(broker: Broker, log: list[str]) -> None:
    assert run_check(settings(broker), log.append), log
    assert any("AMQP connection open" in line for line in log)
    assert any("server: product=RabbitMQ" in line for line in log)


def test_amqp_bad_login(broker: Broker, log: list[str]) -> None:
    assert not run_check(settings(broker, password="wrong"), log.append)
    assert "Authentication failed" in log[-1]


def test_amqp_unknown_vhost(broker: Broker, log: list[str]) -> None:
    assert not run_check(settings(broker, vhost="no-such-vhost"), log.append)
    assert "no-such-vhost" in log[-1]


def test_amqp_missing_queue(broker: Broker, log: list[str]) -> None:
    ok, _sub = subscribe(settings(broker, queue="no-such-queue"), log)
    assert not ok
    assert "NOT_FOUND" in log[-1]


def test_amqp_peek_keeps_messages(broker: Broker, queue: tuple[str, pika.Connection], log: list[str]) -> None:
    name, conn = queue
    ok, sub = subscribe(settings(broker, queue=name), log, stop_after=1.0)
    assert ok, log
    assert sub.received == 5
    assert "■ Stopped" in log[-2]
    assert "5 unacknowledged message(s) returned" in log[-1]
    assert ready(conn, name) == 5


def test_amqp_consume_up_to_limit(broker: Broker, queue: tuple[str, pika.Connection], log: list[str]) -> None:
    name, conn = queue
    ok, sub = subscribe(settings(broker, queue=name, peek=False, max_messages=2), log)
    assert ok, log
    assert sub.received == 2
    assert any("Reached the limit of 2" in line for line in log)
    assert ready(conn, name) == 3


def test_amqp_pattern_filters(broker: Broker, queue: tuple[str, pika.Connection], log: list[str]) -> None:
    name, conn = queue
    ok, sub = subscribe(settings(broker, queue=name, topic="other.#", peek=False, max_messages=3), log)
    assert ok, log
    assert sub.received == 0
    assert sub.skipped == 3
    assert any("prefetch limit" in line for line in log)
    assert ready(conn, name) == 5


def test_amqp_queue_deleted_while_listening(broker: Broker, queue: tuple[str, pika.Connection], log: list[str]) -> None:
    name, conn = queue
    sub = Subscription(on_started=lambda: threading.Timer(0.3, lambda: conn.channel().queue_delete(name)).start())
    assert run_check(settings(broker, queue=name), log.append, sub=sub), log
    assert any("cancelled the subscription" in line for line in log)
    conn.channel().queue_declare(name, durable=True)  # for the fixture's cleanup


def test_amqp_cancel(broker: Broker, queue: tuple[str, pika.Connection], log: list[str]) -> None:
    name, _conn = queue
    cancel = threading.Event()
    sub = Subscription(on_started=lambda: threading.Timer(0.3, cancel.set).start())
    with pytest.raises(CheckCancelled):
        run_check(settings(broker, queue=name), log.append, cancel, sub)


@pytest.fixture
def mqtt_settings(broker: Broker) -> Settings:
    if broker.mqtt_port is None:
        pytest.skip("set RABBITMQ_CHECK_TEST_MQTT_PORT to run MQTT tests")
    return settings(broker, scheme="mqtt", port=str(broker.mqtt_port))


def publish_mqtt(broker: Broker, topic: str, payloads: list[bytes]) -> None:
    client = mqtt.Client(callback_api_version=CallbackAPIVersion.VERSION2)
    client.username_pw_set(broker.username, broker.password)
    assert broker.mqtt_port is not None
    client.connect(broker.host, broker.mqtt_port)
    client.loop_start()
    for payload in payloads:
        client.publish(topic, payload, qos=1).wait_for_publish(3)
    client.disconnect()
    client.loop_stop()


def test_mqtt_connect(mqtt_settings: Settings, log: list[str]) -> None:
    assert run_check(mqtt_settings, log.append), log
    assert any("CONNACK accepted" in line for line in log)


def test_mqtt_bad_login(mqtt_settings: Settings, log: list[str]) -> None:
    mqtt_settings.password = "wrong"
    mqtt_settings.timeout = 8  # RabbitMQ delays refusing a failed MQTT login by ~3 s
    assert not run_check(mqtt_settings, log.append)
    assert "refused MQTT connection" in log[-1]


def test_mqtt_vhost_prefix(mqtt_settings: Settings, log: list[str]) -> None:
    mqtt_settings.vhost = "no-such-vhost"
    assert not run_check(mqtt_settings, log.append)
    assert any(f"'no-such-vhost:{mqtt_settings.username}'" in line for line in log)


def test_mqtt_subscribe(broker: Broker, mqtt_settings: Settings, log: list[str]) -> None:
    topic = f"rmq-check-test/{uuid.uuid4().hex[:8]}"
    mqtt_settings.topic = f"{topic}/#"
    mqtt_settings.max_messages = 2
    sub = Subscription(on_started=lambda: publish_mqtt(broker, f"{topic}/a", [b"one", b"two", b"three"]))
    assert run_check(mqtt_settings, log.append, sub=sub), log
    assert sub.received == 2
    assert any("Reached the limit of 2" in line for line in log)


def test_mqtt_stop(mqtt_settings: Settings, log: list[str]) -> None:
    ok, sub = subscribe(mqtt_settings, log, stop_after=0.5)
    assert ok, log
    assert sub.received == 0
    assert "■ Stopped" in log[-1]


def test_mqtt_invalid_filter(mqtt_settings: Settings, log: list[str]) -> None:
    mqtt_settings.topic = "a/#/b"
    ok, _sub = subscribe(mqtt_settings, log)
    assert not ok
    assert "MQTT subscribe" in log[-1] or "topic filter" in log[-1] or "refused" in log[-1]
