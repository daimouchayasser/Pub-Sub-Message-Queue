import argparse
import json
import socket
import sys
from typing import Any

from protocol import send_json_line, iter_json_lines


def publish(host: str, port: int, topic: str, payload: Any) -> None:
    s = socket.create_connection((host, port))
    r = s.makefile("rb")
    w = s.makefile("wb")
    try:
        send_json_line(w, {"role": "producer"})
        # drain info
        next(iter_json_lines(r), None)
        send_json_line(w, {"action": "publish", "topic": topic, "payload": payload})
        next(iter_json_lines(r), None)
    finally:
        try:
            r.close(); w.close(); s.close()
        except Exception:
            pass


def publish_stream(host: str, port: int, topic: str) -> None:
    s = socket.create_connection((host, port))
    r = s.makefile("rb")
    w = s.makefile("wb")
    try:
        send_json_line(w, {"role": "producer"})
        next(iter_json_lines(r), None)
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                payload = line
            send_json_line(w, {"action": "publish", "topic": topic, "payload": payload})
            next(iter_json_lines(r), None)
    finally:
        try:
            r.close(); w.close(); s.close()
        except Exception:
            pass


def main() -> None:
    p = argparse.ArgumentParser(description="Producer")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--topic", required=True)
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--message", help="A single JSON literal (e.g. '"hello"' or '{...}')")
    group.add_argument("--stdin", action="store_true", help="Read JSON per line from stdin")
    args = p.parse_args()

    if args.message is not None:
        try:
            payload = json.loads(args.message)
        except json.JSONDecodeError:
            payload = args.message
        publish(args.host, args.port, args.topic, payload)
    else:
        publish_stream(args.host, args.port, args.topic)


if __name__ == "__main__":
    main()


