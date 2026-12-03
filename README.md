# RabbitMQ Connection Check

A small terminal UI to test whether you can connect to a RabbitMQ broker via
AMQP 0-9-1 or MQTT, with or without TLS. On failure it tells you at which
step it broke: TCP, the TLS handshake, login, or vhost access.

## Run

With [uv](https://docs.astral.sh/uv/) (dependencies are declared inline in the script):

```sh
uv run main.py
```

Or with pip (Python 3.10+):

```sh
pip install -r requirements.txt
python main.py
```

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

The last inputs, including the Subscribe card, are saved to `.config` next to
`main.py` and filled in on the next start. The password is never saved. `.config` is git-ignored.
