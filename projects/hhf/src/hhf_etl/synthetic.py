"""Synthetic hhf landing data — pure, deterministic, dependency-free.

Produces the SAME three landing shapes the SFTP transfer delivers (see
``projects/hhf/sample_data/landing/``), so the files this writes are ingestible
by ``hhf_etl`` unchanged:

    <output_root>/customers/customers_synthetic_<stamp>.csv
    <output_root>/products/products_synthetic_<stamp>.csv
    <output_root>/chat/chat_synthetic_<stamp>.json      (one JSON ARRAY per file)

Values are written as the RAW STRINGS bronze expects (ids as ``1001``, prices as
``65000.00``), exactly like the SFTP extracts: typing, trimming and id
normalisation belong to the silver layer, not to the generator.

``invalid_ratio`` deliberately corrupts a deterministic subset of rows
(missing required fields, malformed email, negative price, an unsupported chat
role, a bad timestamp) so a pipeline run exercises the dqx quarantine path
instead of only the happy path.

No Spark and no framework import: this module is unit-tested without a session
and called by the ``hhf_synthetic_data`` job entry point
(``src/jobs/hhf/generate_synthetic_data.py``).
"""

from __future__ import annotations

import csv
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

CUSTOMER_COLUMNS = ("customer_id", "customer_name", "email", "city", "created_at", "updated_at")
PRODUCT_COLUMNS = ("product_id", "product_name", "category", "price", "updated_at")
CHAT_FIELDS = ("conversation_id", "message_id", "user_id", "role", "message", "timestamp")

_FIRST_NAMES = (
    "Arun", "Priya", "Rahul", "Meena", "Karthik", "Divya", "Sanjay", "Ananya",
    "Vijay", "Nisha", "Suresh", "Lakshmi", "Gopal", "Revathi", "Aravind", "Kavya",
)  # fmt: skip
_LAST_NAMES = (
    "Kumar", "S", "M", "R", "P", "N", "T", "V", "B", "K", "Iyer", "Reddy",
    "Menon", "Nair", "Pillai", "Sharma",
)  # fmt: skip
_CITIES = (
    "Chennai", "Bengaluru", "Hyderabad", "Coimbatore", "Pune", "Mumbai",
    "Kochi", "Madurai", "Delhi", "Salem", "Erode", "Trichy",
)  # fmt: skip

# (product_name, category, price) — mirrors sample_data/landing/products so a
# synthetic batch and the shipped sample describe the same catalogue.
_CATALOGUE = (
    ("Laptop", "Electronics", 65000.0),
    ("Wireless Mouse", "Accessories", 799.0),
    ("Mechanical Keyboard", "Accessories", 2499.0),
    ("Monitor 24 inch", "Electronics", 11250.0),
    ("Office Chair", "Furniture", 7200.0),
    ("USB-C Hub", "Accessories", 1899.0),
    ("Webcam", "Electronics", 3299.0),
    ("Desk Lamp", "Furniture", 1499.0),
    ("Headset", "Accessories", 4599.0),
    ("External SSD", "Electronics", 8999.0),
)

_USER_LINES = (
    "Hi, I need help tracking my order.",
    "What payment methods do you accept?",
    "Can I return a product after 10 days?",
    "My invoice shows the wrong amount.",
    "Do you deliver to my pin code?",
    "The app keeps logging me out.",
    "How long does refund take?",
)
_ASSISTANT_LINES = (
    "Sure. Please share your order number.",
    "We accept cards, UPI and net banking.",
    "Returns depend on the product category and return policy.",
    "Let me pull up your invoice and check that.",
    "Yes, delivery is available for that pin code.",
    "Please update to the latest app version and try again.",
    "Refunds reach the original payment method in 5-7 business days.",
)

# Deterministic corruption schedules — one per row selected for corruption.
_CUSTOMER_CORRUPTIONS = ("missing_name", "bad_email", "missing_id")
_PRODUCT_CORRUPTIONS = ("missing_name", "negative_price", "missing_id")
_CHAT_CORRUPTIONS = ("bad_role", "missing_conversation", "bad_timestamp")

_BASE_TIMESTAMP = datetime(2026, 1, 5, tzinfo=UTC)


def _iso(moment: datetime) -> str:
    """``2026-01-05T09:15:00Z`` — the format the SFTP extracts use."""
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _random_moment(rng: random.Random, max_days: int = 30) -> datetime:
    return _BASE_TIMESTAMP + timedelta(seconds=rng.randrange(0, max_days * 86400))


def _corrupted_indexes(count: int, invalid_ratio: float, rng: random.Random) -> list[int]:
    """Deterministic selection of rows to corrupt (sorted, so the same seed
    always corrupts the same rows)."""
    if count <= 0 or invalid_ratio <= 0:
        return []
    selected = max(1, round(count * min(invalid_ratio, 1.0)))
    return sorted(rng.sample(range(count), min(selected, count)))


def generate_customers(
    count: int,
    rng: random.Random,
    id_start: int = 1001,
    invalid_ratio: float = 0.0,
) -> list[dict[str, Any]]:
    """``count`` customer rows, ``invalid_ratio`` of them deliberately broken."""
    rows: list[dict[str, Any]] = []
    for offset in range(count):
        name = f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)}"
        created = _random_moment(rng)
        updated = created + timedelta(seconds=rng.randrange(0, 5 * 86400))
        rows.append(
            {
                "customer_id": str(id_start + offset),
                "customer_name": name,
                "email": f"{name.lower().replace(' ', '.')}{offset}@example.com",
                "city": rng.choice(_CITIES),
                "created_at": _iso(created),
                "updated_at": _iso(updated),
            }
        )
    for position, index in enumerate(_corrupted_indexes(count, invalid_ratio, rng)):
        kind = _CUSTOMER_CORRUPTIONS[position % len(_CUSTOMER_CORRUPTIONS)]
        if kind == "missing_name":
            rows[index]["customer_name"] = ""
        elif kind == "bad_email":
            rows[index]["email"] = "not-an-email"
        else:  # missing_id — never a valid customer key
            rows[index]["customer_id"] = ""
    return rows


def generate_products(
    count: int,
    rng: random.Random,
    id_start: int = 2001,
    invalid_ratio: float = 0.0,
) -> list[dict[str, Any]]:
    """``count`` product rows cycling the catalogue, ``invalid_ratio`` broken."""
    rows: list[dict[str, Any]] = []
    for offset in range(count):
        name, category, price = _CATALOGUE[offset % len(_CATALOGUE)]
        # Keep the product NAME distinct per row while the id stays the key.
        variant = offset // len(_CATALOGUE)
        rows.append(
            {
                "product_id": str(id_start + offset),
                "product_name": name if variant == 0 else f"{name} v{variant + 1}",
                "category": category,
                "price": f"{price:.2f}",
                "updated_at": _iso(_random_moment(rng)),
            }
        )
    for position, index in enumerate(_corrupted_indexes(count, invalid_ratio, rng)):
        kind = _PRODUCT_CORRUPTIONS[position % len(_PRODUCT_CORRUPTIONS)]
        if kind == "missing_name":
            rows[index]["product_name"] = ""
        elif kind == "negative_price":
            rows[index]["price"] = "-25.00"
        else:  # missing_id
            rows[index]["product_id"] = ""
    return rows


def generate_chat(
    conversations: int,
    messages_per_conversation: int,
    rng: random.Random,
    conversation_start: int = 1001,
    user_ids: list[str] | None = None,
    invalid_ratio: float = 0.0,
) -> list[dict[str, Any]]:
    """``conversations`` user/assistant exchanges (2+ messages each).

    ``user_ids`` lets the caller tie every conversation to a REAL synthetic
    customer; when omitted, user ids are ``1001..`` in conversation order.
    """
    if messages_per_conversation < 2:
        raise ValueError("messages_per_conversation must be at least 2 (one user turn + one reply)")
    users = list(user_ids) if user_ids else [str(1001 + i) for i in range(max(conversations, 1))]

    records: list[dict[str, Any]] = []
    for offset in range(conversations):
        conversation_id = f"C{conversation_start + offset}"
        user_id = users[offset % len(users)]
        turns = rng.randrange(2, messages_per_conversation + 1)
        moment = _random_moment(rng)
        for turn in range(turns):
            role = "user" if turn % 2 == 0 else "assistant"
            pool = _USER_LINES if role == "user" else _ASSISTANT_LINES
            records.append(
                {
                    "conversation_id": conversation_id,
                    "message_id": f"M{conversation_start + offset}{turn + 1:02d}",
                    "user_id": int(user_id) if str(user_id).isdigit() else user_id,
                    "role": role,
                    "message": rng.choice(pool),
                    "timestamp": _iso(moment),
                }
            )
            moment += timedelta(seconds=rng.randrange(15, 180))

    for position, index in enumerate(_corrupted_indexes(len(records), invalid_ratio, rng)):
        kind = _CHAT_CORRUPTIONS[position % len(_CHAT_CORRUPTIONS)]
        if kind == "bad_role":
            records[index]["role"] = "system"  # outside the allowed business roles
        elif kind == "missing_conversation":
            records[index]["conversation_id"] = None
        else:  # bad_timestamp
            records[index]["timestamp"] = "not-a-timestamp"
    return records


def write_csv(path: Path, columns: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(columns))
        writer.writeheader()
        writer.writerows(rows)


def write_json_array(path: Path, records: list[dict[str, Any]]) -> None:
    """One JSON ARRAY per file — what the bronze Auto Loader flow reads
    (``multiLine: "true"``)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(records, handle, indent=2)
        handle.write("\n")


def generate(
    output_root: str | Path,
    customers: int = 50,
    products: int = 20,
    conversations: int = 25,
    messages_per_conversation: int = 4,
    seed: int = 0,
    invalid_ratio: float = 0.05,
    stamp: str | None = None,
) -> dict[str, Any]:
    """Write one synthetic batch under ``output_root`` and return a summary.

    ``output_root`` is a UC Volume folder (``/Volumes/<catalog>/<schema>/<volume>``)
    that must ALREADY exist — creating governance objects is bootstrap's job, so
    a missing volume fails here instead of silently writing somewhere else.

    Ids advance with ``seed`` (``1001 + seed * 1000``), so each seed describes its
    own key range while staying perfectly reproducible.
    """
    root = Path(output_root)
    if not root.is_dir():
        raise FileNotFoundError(
            f"synthetic output root {root} does not exist — create the volume first "
            "(e.g. `databricks volumes create <catalog> <schema> synthetic MANAGED`) "
            "or point --output-path at an existing Volume folder"
        )

    batch_stamp = stamp or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    id_start = 1001 + seed * 1000
    rng = random.Random(seed)

    customer_rows = generate_customers(customers, rng, id_start, invalid_ratio)
    product_rows = generate_products(products, rng, 2001 + seed * 1000, invalid_ratio)
    chat_rows = generate_chat(
        conversations,
        messages_per_conversation,
        rng,
        conversation_start=id_start,
        user_ids=[row["customer_id"] for row in customer_rows if row["customer_id"]],
        invalid_ratio=invalid_ratio,
    )

    customer_path = root / "customers" / f"customers_synthetic_{batch_stamp}.csv"
    product_path = root / "products" / f"products_synthetic_{batch_stamp}.csv"
    chat_path = root / "chat" / f"chat_synthetic_{batch_stamp}.json"

    write_csv(customer_path, CUSTOMER_COLUMNS, customer_rows)
    write_csv(product_path, PRODUCT_COLUMNS, product_rows)
    write_json_array(chat_path, chat_rows)

    return {
        "output_root": str(root),
        "batch_stamp": batch_stamp,
        "seed": seed,
        "invalid_ratio": invalid_ratio,
        "customers": {"path": str(customer_path), "rows": len(customer_rows)},
        "products": {"path": str(product_path), "rows": len(product_rows)},
        "chat": {"path": str(chat_path), "rows": len(chat_rows)},
    }
