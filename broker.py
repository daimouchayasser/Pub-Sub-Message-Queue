import argparse
import json
import socket
import threading
from typing import Dict, Set, Tuple

from protocol import iter_json_lines, send_json_line, json_dumps, require_fields
from storage import Storage


class Broker:
    def __init__(self, host: str, port: int, db_path: str = "queue.db") -> None:
        self.host = host
        self.port = port
        self.storage = Storage(db_path)
        self._server_socket: socket.socket | None = None
        self._lock = threading.RLock()
        # topic -> set of (consumer_id, writer)
        self.subscribers: Dict[str, Set[Tuple[str, socket.SocketIO]]] = {}

    def start(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(128)
        self._server_socket = server
        print(f"Broker listening on {self.host}:{self.port}")
        try:
            while True:
                conn, addr = server.accept()
                t = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
                t.start()
        finally:
            server.close()

    def _handle_client(self, conn: socket.socket, addr) -> None:
        file_r = conn.makefile("rb")
        file_w = conn.makefile("wb")
        try:
            # Expect a role declaration
            for msg in iter_json_lines(file_r):
                role = msg.get("role")
                if role == "producer":
                    self._handle_producer(file_r, file_w)
                    break
                if role == "consumer":
                    self._handle_consumer(file_r, file_w)
                    break
                # If first message is not a role, continue reading until role provided
        except Exception as e:
            try:
                send_json_line(file_w, {"action": "error", "message": f"connection error: {e}"})
            except Exception:
                pass
        finally:
            try:
                file_r.close()
                file_w.close()
            except Exception:
                pass
            conn.close()

    def _handle_producer(self, file_r, file_w) -> None:
        send_json_line(file_w, {"action": "info", "message": "producer connected"})
        for msg in iter_json_lines(file_r):
            if msg.get("action") != "publish":
                send_json_line(file_w, {"action": "error", "message": "expected publish"})
                continue
            missing = require_fields(msg, ["topic", "payload"])
            if missing:
                send_json_line(file_w, {"action": "error", "message": f"missing field {missing}"})
                continue
            topic = str(msg["topic"])
            payload_json = json_dumps(msg["payload"]) if not isinstance(msg["payload"], str) else msg["payload"]
            with self._lock:
                consumer_ids = [cid for (cid, _w) in self.subscribers.get(topic, set())]
            message_id = self.storage.create_message(topic, payload_json, consumer_ids)
            # Push to currently connected subscribers immediately
            with self._lock:
                for (cid, w) in list(self.subscribers.get(topic, set())):
                    try:
                        send_json_line(w, {"action": "deliver", "topic": topic, "message_id": message_id, "payload": json.loads(payload_json)})
                    except Exception:
                        # Drop broken subscriber writer; they'll reconnect
                        self._remove_subscriber(topic, cid, w)
            send_json_line(file_w, {"action": "info", "message": "published", "message_id": message_id})

    def _handle_consumer(self, file_r, file_w) -> None:
        send_json_line(file_w, {"action": "info", "message": "consumer connected"})
        consumer_id: str | None = None
        topic: str | None = None

        for msg in iter_json_lines(file_r):
            action = msg.get("action")
            if action == "subscribe":
                missing = require_fields(msg, ["topic", "consumer_id"])
                if missing:
                    send_json_line(file_w, {"action": "error", "message": f"missing field {missing}"})
                    continue
                topic = str(msg["topic"]) 
                consumer_id = str(msg["consumer_id"]) 
                # Register subscriber
                with self._lock:
                    writers = self.subscribers.setdefault(topic, set())
                    # Remove any existing stale entry for this consumer_id
                    writers = {t for t in writers if t[0] != consumer_id}
                    self.subscribers[topic] = writers
                    writers.add((consumer_id, file_w))
                # Enqueue only new messages after the current max id
                last_id = self.storage.get_last_message_id(topic)
                self.storage.add_deliveries_for_new_subscriber(topic, consumer_id, last_id)
                # Send pending (which includes any not-yet-acked or new)
                for (mid, payload_json) in self.storage.get_pending_for_consumer(consumer_id, topic):
                    try:
                        send_json_line(file_w, {"action": "deliver", "topic": topic, "message_id": mid, "payload": json.loads(payload_json)})
                    except Exception:
                        pass
                send_json_line(file_w, {"action": "info", "message": f"subscribed to {topic}"})
            elif action == "ack":
                missing = require_fields(msg, ["topic", "message_id"])
                if missing:
                    send_json_line(file_w, {"action": "error", "message": f"missing field {missing}"})
                    continue
                if consumer_id is None:
                    send_json_line(file_w, {"action": "error", "message": "subscribe first"})
                    continue
                ack_topic = str(msg["topic"])
                mid = int(msg["message_id"])
                self.storage.mark_acked(consumer_id, ack_topic, mid)
            else:
                send_json_line(file_w, {"action": "error", "message": "unknown action"})

        # On disconnect
        if consumer_id and topic:
            with self._lock:
                for (cid, w) in list(self.subscribers.get(topic, set())):
                    if cid == consumer_id and w is file_w:
                        self._remove_subscriber(topic, cid, w)

    def _remove_subscriber(self, topic: str, consumer_id: str, writer) -> None:
        with self._lock:
            writers = self.subscribers.get(topic)
            if not writers:
                return
            try:
                writers.remove((consumer_id, writer))
            except KeyError:
                pass


def main() -> None:
    p = argparse.ArgumentParser(description="Pub/Sub Broker")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--db", default="queue.db")
    args = p.parse_args()

    broker = Broker(args.host, args.port, args.db)
    broker.start()


if __name__ == "__main__":
    main()


