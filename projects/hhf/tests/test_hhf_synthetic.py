"""Unit tests for the synthetic landing-data generator (no Spark involved).

Covers the two things the ``hhf_synthetic_data`` job depends on: the files it
writes are the landing shapes ``hhf_etl`` reads, and a batch is reproducible
from its seed (so a sample dataset can be regenerated exactly).
"""

from __future__ import annotations

import csv
import importlib.util
import json
from pathlib import Path

import pytest

from hhf_etl.synthetic import (
    CHAT_FIELDS,
    CUSTOMER_COLUMNS,
    PRODUCT_COLUMNS,
    generate,
    generate_chat,
)

ENTRY_POINT = (
    Path(__file__).resolve().parents[1] / "src" / "jobs" / "hhf" / "generate_synthetic_data.py"
)


def _load_entry_point():
    """Import the job script by path — it is a workspace file, not a package."""
    spec = importlib.util.spec_from_file_location("hhf_generate_synthetic_data", ENTRY_POINT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def _batch(tmp_path: Path, **overrides):
    kwargs = {
        "customers": 12,
        "products": 6,
        "conversations": 9,
        "messages_per_conversation": 2,
        "seed": 1,
        "invalid_ratio": 0.0,
        "stamp": "20260101T000000Z",
    }
    kwargs.update(overrides)
    return generate(tmp_path, **kwargs)


def test_generate_writes_the_three_landing_shapes(tmp_path):
    summary = _batch(tmp_path)

    customer_path = Path(summary["customers"]["path"])
    product_path = Path(summary["products"]["path"])
    chat_path = Path(summary["chat"]["path"])

    assert customer_path.parent == tmp_path / "customers"
    assert product_path.parent == tmp_path / "products"
    assert chat_path.parent == tmp_path / "chat"
    assert customer_path.name.endswith("_20260101T000000Z.csv")

    header, rows = _read_csv(customer_path)
    assert header == list(CUSTOMER_COLUMNS)
    assert len(rows) == summary["customers"]["rows"] == 12

    header, rows = _read_csv(product_path)
    assert header == list(PRODUCT_COLUMNS)
    assert len(rows) == summary["products"]["rows"] == 6

    records = json.loads(chat_path.read_text(encoding="utf-8"))
    assert len(records) == summary["chat"]["rows"]
    assert all(set(record) == set(CHAT_FIELDS) for record in records)


def test_generate_is_reproducible_from_the_seed(tmp_path):
    for name in ("a", "b"):
        (tmp_path / name).mkdir()
    first = _batch(tmp_path / "a")
    second = _batch(tmp_path / "b")

    for dataset in ("customers", "products", "chat"):
        one = Path(first[dataset]["path"]).read_bytes()
        two = Path(second[dataset]["path"]).read_bytes()
        assert one == two, dataset


def test_seed_advances_the_business_key_range(tmp_path):
    for name in ("seed0", "seed5"):
        (tmp_path / name).mkdir()
    default_seed = _batch(tmp_path / "seed0", seed=0)
    later_seed = _batch(tmp_path / "seed5", seed=5)

    _, rows_a = _read_csv(Path(default_seed["customers"]["path"]))
    _, rows_b = _read_csv(Path(later_seed["customers"]["path"]))

    assert rows_a[0]["customer_id"] == "1001"
    assert rows_b[0]["customer_id"] == "6001"
    assert not {row["customer_id"] for row in rows_a} & {row["customer_id"] for row in rows_b}


def test_clean_batch_has_no_obvious_quality_violations(tmp_path):
    summary = _batch(tmp_path)

    _, customers = _read_csv(Path(summary["customers"]["path"]))
    assert all(row["customer_id"] for row in customers)
    assert all(row["customer_name"] for row in customers)
    assert all("@" in row["email"] for row in customers)

    _, products = _read_csv(Path(summary["products"]["path"]))
    assert all(row["product_id"] for row in products)
    assert all(float(row["price"]) > 0 for row in products)

    records = json.loads(Path(summary["chat"]["path"]).read_text(encoding="utf-8"))
    assert {record["role"] for record in records} == {"user", "assistant"}
    assert all(record["conversation_id"] for record in records)
    assert all(record["timestamp"].endswith("Z") for record in records)


def test_invalid_ratio_injects_quarantine_rows(tmp_path):
    summary = _batch(tmp_path, invalid_ratio=0.5)

    _, customers = _read_csv(Path(summary["customers"]["path"]))
    assert any(not row["customer_id"] for row in customers)
    assert any(row["customer_name"] == "" for row in customers)
    assert any(row["email"] == "not-an-email" for row in customers)

    _, products = _read_csv(Path(summary["products"]["path"]))
    assert any(float(row["price"]) < 0 for row in products)
    assert any(not row["product_id"] for row in products)

    records = json.loads(Path(summary["chat"]["path"]).read_text(encoding="utf-8"))
    assert any(record["role"] == "system" for record in records)
    assert any(record["conversation_id"] is None for record in records)
    assert any(record["timestamp"] == "not-a-timestamp" for record in records)


def test_chat_conversations_reference_real_customers(tmp_path):
    summary = _batch(tmp_path)

    _, customers = _read_csv(Path(summary["customers"]["path"]))
    known = {row["customer_id"] for row in customers}
    records = json.loads(Path(summary["chat"]["path"]).read_text(encoding="utf-8"))

    assert {str(record["user_id"]) for record in records} <= known


def test_chat_requires_at_least_one_exchange():
    import random

    with pytest.raises(ValueError, match="at least 2"):
        generate_chat(1, 1, random.Random(0))


def test_missing_output_root_fails_with_actionable_message(tmp_path):
    with pytest.raises(FileNotFoundError, match="does not exist"):
        generate(tmp_path / "no-such-volume")


def test_entry_point_resolves_flags_and_writes(tmp_path):
    module = _load_entry_point()
    exit_code = module.main(
        [
            "--output-path",
            str(tmp_path),
            "--customers",
            "4",
            "--products",
            "2",
            "--conversations",
            "3",
            "--messages-per-conversation",
            "2",
            "--seed",
            "7",
            "--invalid-ratio",
            "0",
        ]
    )

    assert exit_code == 0
    assert len(list((tmp_path / "customers").glob("*.csv"))) == 1
    assert len(list((tmp_path / "products").glob("*.csv"))) == 1
    assert len(list((tmp_path / "chat").glob("*.json"))) == 1


def test_entry_point_rejects_a_missing_flag(tmp_path):
    module = _load_entry_point()
    with pytest.raises(ValueError, match="Missing CLI parameter"):
        module.main(["--output-path", str(tmp_path)])
