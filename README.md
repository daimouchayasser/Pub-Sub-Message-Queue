## Pub/Sub Message Queue (Python, TCP, SQLite)

A minimal publish-subscribe message queue system with persistence and TCP sockets.

### Components
- **Broker**: Manages topics, subscriptions, delivery, and acknowledgments.
- **Producer**: Publishes messages to a topic over TCP.
- **Consumer**: Subscribes to a topic and receives messages. Sends ACKs back to the broker.

### Persistence Model
- Messages are stored in SQLite (`queue.db`) when published.
- For each active subscriber at publish time, a delivery record is created.
- A message is deleted once it has been ACKed by all subscribers that it was delivered to.
- When a consumer reconnects, any of its pending unacked deliveries will be redelivered.

Note: New subscribers receive messages published after they subscribe (no historical replay for messages published before subscription time).

### Protocol (JSON Lines over TCP)
Each frame is a single JSON object followed by a `\n`.

- From Producer to Broker:
  - `{ "role": "producer" }`
  - `{ "action": "publish", "topic": "<topic>", "payload": <any_json> }`

- From Consumer to Broker:
  - `{ "role": "consumer" }`
  - `{ "action": "subscribe", "topic": "<topic>", "consumer_id": "<stable-id>" }`
  - `{ "action": "ack", "topic": "<topic>", "message_id": <int> }`

- From Broker to Consumer:
  - `{ "action": "deliver", "topic": "<topic>", "message_id": <int>, "payload": <any_json> }`
  - `{ "action": "info", "message": "<text>" }`
  - `{ "action": "error", "message": "<text>" }`

### Quickstart

1) Start the broker (default host `127.0.0.1`, port `5000`):

```bash
python3 broker.py --host 127.0.0.1 --port 5000
```

2) Start a consumer (choose a stable `consumer_id` per logical consumer):

```bash
python3 consumer.py --topic news --consumer-id alice --host 127.0.0.1 --port 5000
```

3) Publish messages:

```bash
python3 producer.py --topic news --message '"hello world"' --host 127.0.0.1 --port 5000
# Or stream from stdin (one JSON value per line):
echo '{"title":"breaking","id":1}' | python3 producer.py --topic news --stdin --host 127.0.0.1 --port 5000
```

The consumer prints delivered messages and auto-ACKs them.

### Files
- `broker.py`: TCP broker server.
- `storage.py`: SQLite persistence layer.
- `protocol.py`: JSON-lines framing utilities.
- `producer.py`: Producer CLI.
- `consumer.py`: Consumer CLI.

### Development Notes
- No external dependencies. Uses Python standard library only.
- SQLite DB file: `queue.db` in project root.
- The broker is multi-threaded (one thread per connection).

### Limitations
- Exactly-once delivery is not guaranteed; duplicates may occur on reconnects before ACK. Clients should be idempotent.
- New subscribers receive messages published after they subscribe.

