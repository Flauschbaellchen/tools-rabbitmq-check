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

| Key      | Action                                     |
|----------|--------------------------------------------|
| `ctrl+t` | Test connection                            |
| `ctrl+l` | Clear the output                           |
| `esc`    | Stop a running check, or quit when idle    |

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

The last inputs are saved to `.config` next to `main.py` and filled in on the
next start. The password is never saved. `.config` is git-ignored.
