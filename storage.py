import sqlite3
import threading
from typing import Any, Iterable, List, Optional, Tuple


class Storage:
    def __init__(self, db_path: str = "queue.db") -> None:
        self.db_path = db_path
        self._lock = threading.RLock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS messages (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        topic TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS deliveries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        message_id INTEGER NOT NULL,
                        topic TEXT NOT NULL,
                        consumer_id TEXT NOT NULL,
                        acked INTEGER DEFAULT 0,
                        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                        FOREIGN KEY(message_id) REFERENCES messages(id) ON DELETE CASCADE
                    );
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_deliveries_consumer ON deliveries(consumer_id, topic, acked)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_messages_topic ON messages(topic)"
                )
                conn.commit()
            finally:
                conn.close()

    def create_message(self, topic: str, payload_json: str, consumer_ids: Iterable[str]) -> int:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    "INSERT INTO messages(topic, payload) VALUES (?, ?)",
                    (topic, payload_json),
                )
                message_id = cur.lastrowid
                rows = [(message_id, topic, cid) for cid in consumer_ids]
                if rows:
                    cur.executemany(
                        "INSERT INTO deliveries(message_id, topic, consumer_id) VALUES (?, ?, ?)",
                        rows,
                    )
                conn.commit()
                return int(message_id)
            finally:
                conn.close()

    def get_pending_for_consumer(self, consumer_id: str, topic: str) -> List[Tuple[int, str]]:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    SELECT m.id, m.payload
                    FROM deliveries d
                    JOIN messages m ON m.id = d.message_id
                    WHERE d.consumer_id = ? AND d.topic = ? AND d.acked = 0
                    ORDER BY m.id ASC
                    """,
                    (consumer_id, topic),
                )
                return [(int(mid), payload) for (mid, payload) in cur.fetchall()]
            finally:
                conn.close()

    def mark_acked(self, consumer_id: str, topic: str, message_id: int) -> None:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute(
                    "UPDATE deliveries SET acked = 1 WHERE consumer_id = ? AND topic = ? AND message_id = ?",
                    (consumer_id, topic, message_id),
                )
                # Delete message if all deliveries acked
                cur.execute(
                    "SELECT COUNT(*) FROM deliveries WHERE message_id = ? AND acked = 0",
                    (message_id,),
                )
                remaining = cur.fetchone()[0]
                if remaining == 0:
                    cur.execute("DELETE FROM messages WHERE id = ?", (message_id,))
                conn.commit()
            finally:
                conn.close()

    def add_deliveries_for_new_subscriber(self, topic: str, consumer_id: str, starting_after_id: Optional[int]) -> None:
        """
        Enqueue only messages published after subscription time (no replay):
        starting_after_id is the last known message id at time of subscription; deliver greater ids.
        """
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                if starting_after_id is None:
                    cur.execute(
                        "INSERT INTO deliveries(message_id, topic, consumer_id) SELECT id, ?, ? FROM messages WHERE topic = ?",
                        (topic, consumer_id, topic),
                    )
                else:
                    cur.execute(
                        "INSERT INTO deliveries(message_id, topic, consumer_id) SELECT id, ?, ? FROM messages WHERE topic = ? AND id > ?",
                        (topic, consumer_id, topic, starting_after_id),
                    )
                conn.commit()
            finally:
                conn.close()

    def get_last_message_id(self, topic: str) -> Optional[int]:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute("SELECT MAX(id) FROM messages WHERE topic = ?", (topic,))
                row = cur.fetchone()
                return int(row[0]) if row and row[0] is not None else None
            finally:
                conn.close()


