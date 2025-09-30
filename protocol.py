import json
from typing import Any, Dict, Optional, IO


def json_dumps(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def send_json_line(file_obj: IO[bytes], obj: Dict[str, Any]) -> None:
    data = (json_dumps(obj) + "\n").encode("utf-8")
    file_obj.write(data)
    file_obj.flush()


def iter_json_lines(file_obj: IO[bytes]):
    for raw in file_obj:
        line = raw.decode("utf-8").strip()
        if not line:
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            # Skip malformed lines; caller may handle protocol errors.
            continue


def require_fields(data: Dict[str, Any], fields: list[str]) -> Optional[str]:
    for f in fields:
        if f not in data:
            return f
    return None


