import hashlib
import sqlite3
from pathlib import Path

from models.order import Order

DB_PATH = Path(__file__).with_name("orders.db")


def connect() -> sqlite3.Connection:
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    return connection


def initialize_database() -> None:
    with connect() as db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                body TEXT NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                request_hash TEXT NOT NULL,
                order_id TEXT NOT NULL REFERENCES orders(id)
            )"""
        )


def request_hash(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def find_idempotent(key: str) -> tuple[str, str] | None:
    with connect() as db:
        row = db.execute(
            "SELECT request_hash, order_id FROM idempotency_keys WHERE key = ?", (key,)
        ).fetchone()
    return (row["request_hash"], row["order_id"]) if row else None


def save_order(order: Order, key: str, payload_hash: str) -> None:
    with connect() as db:
        db.execute("INSERT INTO orders(id, body) VALUES (?, ?)",
                   (str(order.id), order.model_dump_json()))
        db.execute(
            "INSERT INTO idempotency_keys(key, request_hash, order_id) VALUES (?, ?, ?)",
            (key, payload_hash, str(order.id)),
        )


def get_order(order_id: str) -> Order | None:
    with connect() as db:
        row = db.execute("SELECT body FROM orders WHERE id = ?", (order_id,)).fetchone()
    return Order.model_validate_json(row["body"]) if row else None
