import argparse
import socket
from typing import Optional

from protocol import send_json_line, iter_json_lines


def consume(host: str, port: int, topic: str, consumer_id: str, auto_ack: bool = True) -> None:
    s = socket.create_connection((host, port))
    r = s.makefile("rb")
    w = s.makefile("wb")
    try:
        send_json_line(w, {"role": "consumer"})
        next(iter_json_lines(r), None)
        send_json_line(w, {"action": "subscribe", "topic": topic, "consumer_id": consumer_id})
        for msg in iter_json_lines(r):
            action = msg.get("action")
            if action == "deliver":
                print(f"{msg['topic']} #{msg['message_id']}: {msg['payload']}")
                if auto_ack:
                    send_json_line(w, {"action": "ack", "topic": msg["topic"], "message_id": int(msg["message_id"])})
            elif action in ("info", "error"):
                print(f"[{action}] {msg.get('message')}")
            else:
                print(f"[unknown] {msg}")
    finally:
        try:
            r.close(); w.close(); s.close()
        except Exception:
            pass


def main() -> None:
    p = argparse.ArgumentParser(description="Consumer")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--topic", required=True)
    p.add_argument("--consumer-id", required=True)
    p.add_argument("--no-auto-ack", action="store_true", help="Print without sending ACKs")
    args = p.parse_args()

    consume(args.host, args.port, args.topic, args.consumer_id, auto_ack=not args.no_auto_ack)


if __name__ == "__main__":
    main()


