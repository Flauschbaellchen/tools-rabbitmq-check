# RabbitMQ Connection Check

A small terminal UI to test whether you can connect to a RabbitMQ broker via
AMQP 0-9-1 or MQTT, with or without TLS. On failure it tells you at which
step it broke: TCP, the TLS handshake, login, or vhost access.

## Install and run

Python 3.15 or newer. With [uv](https://docs.astral.sh/uv/):

```sh
uv tool install -e .      # installs the `rabbitmq-check` command
rabbitmq-check
```

Or straight from the source tree, without installing: `uv run rabbitmq-check`.
With pip: `pip install -e .`, then `rabbitmq-check` (or `python -m rabbitmq_check`).

Install it editable (`-e`), as above, so that it keeps its settings in the
project directory (see [Saved settings](#saved-settings)).

## Usage

1. **Server**: choose the protocol. Picking one fills in its default port:

   | Protocol | Port | Description   |
   |----------|------|---------------|
   | `amqp`   | 5672 | AMQP (plain)  |
   | `amqps`  | 5671 | AMQP over TLS |
   | `mqtt`   | 1883 | MQTT (plain)  |
   | `mqtts`  | 8883 | MQTT over TLS |

   Then enter the host, and optionally the vhost (empty means `/`) and a timeout.
2. **Authentication**: choose one of:
   - *Username / Password*: if left empty, both default to `guest`.
   - *TLS client certificate*: give a certificate file and, optionally, a key
     file. This only works with `amqps` or `mqtts`.
3. **TLS**: optionally give a CA file (empty means the system CAs), and choose
   whether the server certificate is verified.
4. Press **Test connection** (or `ctrl+t`). The output panel shows each step
   and how long it took.
5. Optionally, press **Subscribe** (or `ctrl+s`, or `enter` in a Subscribe
   field) to connect and then show incoming messages, to check whether
   messages reach a queue. See [Subscribing](#subscribing).

| Key      | Action                                                  |
|----------|---------------------------------------------------------|
| `ctrl+t` | Test connection                                         |
| `ctrl+s` | Test connection, then subscribe                         |
| `ctrl+l` | Clear the output                                        |
| `ctrl+c` | Copy the text selected (by dragging) in the output, as plain text |
| `esc`    | End a subscription, stop a running check, or quit when idle |

## Subscribing

The **Subscribe** card sets what to listen to:

| Field         | AMQP                                                    | MQTT                         |
|---------------|---------------------------------------------------------|------------------------------|
| Queue         | the queue to read (required)                            | not used                     |
| Topic pattern | routing key filter, e.g. `orders.*.eu`; empty = `#` (all) | topic filter, e.g. `sensors/+/temp`; empty = `#` (all) |
| Max messages  | stop after this many messages (default 100)             | same                         |
| Peek          | on by default: leave the messages in the queue          | not used                     |

Each message is logged with its routing key or topic, size, properties and
headers, and the start of its body (binary bodies as hex). The status shows
the running count. Press `esc` to end the subscription.

**AMQP** reads the queue directly:

- **Peek (default)** leaves every message in the queue. The messages are
  received but never acknowledged, and when the subscription ends they are
  handed back with an explicit `nack`/requeue, normally in their original order. They come
  back marked as *redelivered*. While the subscription runs, they are held by
  this tool and not delivered to other consumers. On quorum queues the
  explicit requeue does not count towards the delivery limit (closing the
  channel instead would). At most *Max messages* are held, so the peek stops
  there. A queue with more messages shows only the first ones.
- **Consume** (peek unchecked) acknowledges, and so removes, each message it
  shows. Only messages matching the pattern are removed; the others go back to
  the queue. If the queue has other consumers, the log warns that messages are
  shared between them and this tool.
- The pattern uses topic exchange syntax: words are separated by `.`, `*`
  matches one word and `#` matches zero or more. It filters what is shown; it
  does not change any bindings. Messages that don't match still count towards
  the *Max messages* window, because they are held until the end.

**MQTT** subscribes to the topic filter (QoS 1, clean session). RabbitMQ
creates a queue just for this subscription and removes it on disconnect, so
other consumers are not affected. It receives messages published to the
MQTT topic exchange (`amq.topic` by default), where the AMQP routing key
`a.b.c` appears as the topic `a/b/c`.

## What is checked

1. A TCP connection to `host:port`.
2. For TLS protocols, the TLS handshake. The log shows the TLS version, the
   cipher, and the server certificate's subject, issuer and expiry date.
3. The protocol login:
   - **AMQP** opens a connection on the vhost (it logs the server product,
     version and cluster name), then opens a channel.
   - **MQTT** (3.1.1) waits for the broker to accept the connection (CONNACK).
     If you set a vhost, the username is sent as `vhost:username`, which is
     how RabbitMQ's MQTT plugin selects the vhost.

## Saved settings

The last inputs, including the Subscribe card, are saved to `.config` in the
project directory and filled in on the next start. The password is never
saved. `.config` is git-ignored.

A regular (non-editable) install has no project directory; it saves to
`$XDG_CONFIG_HOME/rabbitmq-check/settings.ini` (`~/.config/rabbitmq-check/settings.ini`
when `XDG_CONFIG_HOME` is unset) instead.

## Development

```sh
uv sync                                  # creates .venv with the dev tools
uv run pre-commit install --install-hooks
```

The project is laid out as a package under `src/rabbitmq_check/`:

| Module        | Contents                                              |
|---------------|-------------------------------------------------------|
| `settings.py` | the `Settings` dataclass and the settings file        |
| `checks.py`   | the TCP/TLS/AMQP/MQTT checks and subscriptions (no UI) |
| `app.py`      | the Textual UI and the `main()` entry point           |

Checks and tools, all configured in `pyproject.toml`:

| Tool                 | Run with                         | In pre-commit |
|----------------------|----------------------------------|---------------|
| ruff (lint + format) | `uv run ruff check`, `uv run ruff format` | on commit |
| mypy                 | `uv run mypy`                    | on commit     |
| bandit               | `uv run bandit -c pyproject.toml -r src` | on commit |
| pytest + coverage    | `uv run pytest`                  | unit tests, on push |

`pre-commit` also keeps `uv.lock` in sync and runs the usual whitespace,
YAML/TOML and private key checks.

### Tests

`uv run pytest` runs the unit and UI tests (UI tests use Textual's headless
`run_test`). The integration tests in `tests/test_integration.py` need a
RabbitMQ broker with the MQTT plugin and are skipped otherwise. The coverage
gate (90 %) applies to the full run; the pre-push hook runs the unit tests
alone with a lower gate.

A throwaway broker in Docker, with the MQTT plugin and a `test` user:

```sh
echo '[rabbitmq_mqtt].' > /tmp/enabled_plugins
docker run -d --rm --name rmq-test -p 5672:5672 -p 1883:1883 \
    -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test \
    -v /tmp/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro rabbitmq:4

RABBITMQ_CHECK_TEST_PORT=5672 RABBITMQ_CHECK_TEST_MQTT_PORT=1883 \
RABBITMQ_CHECK_TEST_USER=test RABBITMQ_CHECK_TEST_PASSWORD=test uv run pytest
```

| Variable                        | Default     |
|---------------------------------|-------------|
| `RABBITMQ_CHECK_TEST_HOST`      | `127.0.0.1` |
| `RABBITMQ_CHECK_TEST_PORT`      | (unset: integration tests skipped) |
| `RABBITMQ_CHECK_TEST_MQTT_PORT` | (unset: MQTT tests skipped) |
| `RABBITMQ_CHECK_TEST_USER`      | `guest`     |
| `RABBITMQ_CHECK_TEST_PASSWORD`  | `guest`     |

RabbitMQ lets `guest` log in from localhost only, so a broker in Docker needs its own user.
