"""Unit tests for the pure hhf transforms (no framework wiring involved)."""

from datetime import datetime

from pyspark.sql import Row

from datalab.framework.registry import TRANSFORMS, import_modules
from hhf_etl.transforms.chat import chat_analytics
from hhf_etl.transforms.common import (
    coalesce_columns,
    dedupe_latest,
    lowercase,
    normalize_numeric_id,
    trim_strings,
)
from hhf_etl.transforms.customers import customer_summary
from hhf_etl.transforms.products import product_summary

MODULES = [
    "hhf_etl.transforms.common",
    "hhf_etl.transforms.customers",
    "hhf_etl.transforms.products",
    "hhf_etl.transforms.chat",
]


def test_every_yaml_function_is_registered():
    import_modules(MODULES)  # the same mechanism domain.yml `imports:` uses
    for name in [
        "hhf.add_ingestion_metadata",
        "hhf.trim_strings",
        "hhf.lowercase",
        "hhf.normalize_numeric_id",
        "hhf.coalesce_columns",
        "hhf.dedupe_latest",
        "hhf.customer_summary",
        "hhf.product_summary",
        "hhf.chat_analytics",
    ]:
        assert name in TRANSFORMS, name


def test_normalize_numeric_id(spark):
    df = spark.createDataFrame([("1001.0",), (" 1002 ",), ("",), (None,), ("A-7",)], "id string")
    assert [r.id for r in normalize_numeric_id(df, ["id"]).collect()] == [
        "1001",
        "1002",
        None,
        None,
        "A-7",
    ]


def test_trim_strings_blank_becomes_null_and_lowercase(spark):
    df = spark.createDataFrame([("  Priya S ", " PRIYA.S@Example.com "), ("   ", None)], "n string, e string")
    out = lowercase(trim_strings(df, ["n", "e"]), ["e"]).collect()
    assert (out[0].n, out[0].e) == ("Priya S", "priya.s@example.com")
    assert (out[1].n, out[1].e) == (None, None)


def test_coalesce_columns(spark):
    ts = datetime(2026, 1, 5, 9, 0)
    df = spark.createDataFrame([(None, ts), (ts.replace(hour=10), ts)], "a timestamp, b timestamp")
    out = [r.seq for r in coalesce_columns(df, "seq", ["a", "b"]).collect()]
    assert out == [ts, ts.replace(hour=10)]


def test_dedupe_latest_keeps_newest_and_all_null_keys(spark):
    df = spark.createDataFrame(
        [
            ("P1", "old", datetime(2026, 1, 1)),
            ("P1", "new", datetime(2026, 1, 2)),
            ("P2", "only", None),
            (None, "orphan-a", datetime(2026, 1, 1)),
            (None, "orphan-b", datetime(2026, 1, 1)),
        ],
        "product_id string, v string, updated_at timestamp",
    )
    out = dedupe_latest(df, keys=["product_id"], order_by=["updated_at"]).collect()
    by_key = {}
    for r in out:
        by_key.setdefault(r.product_id, []).append(r.v)
    assert by_key["P1"] == ["new"]
    assert by_key["P2"] == ["only"]
    # NULL keys are never collapsed → each reaches the quarantine on its own
    assert sorted(by_key[None]) == ["orphan-a", "orphan-b"]


def test_customer_summary(spark):
    df = spark.createDataFrame(
        [
            Row(customer_id="1", city="Chennai", email="a@x.com", created_at=datetime(2026, 1, 1), updated_at=None),
            Row(customer_id="2", city="Chennai", email=None, created_at=datetime(2026, 1, 3), updated_at=None),
            Row(customer_id="3", city="Pune", email="c@x.com", created_at=datetime(2026, 1, 2), updated_at=None),
        ],
        "customer_id string, city string, email string, created_at timestamp, updated_at timestamp",
    )
    rows = {(r.summary_level, r.city): r for r in customer_summary(df).collect()}
    overall = rows[("overall", None)]
    assert (overall.customer_count, overall.valid_email_count) == (3, 2)
    assert rows[("city", "Chennai")].customer_count == 2
    assert rows[("city", "Chennai")].valid_email_count == 1
    # silver→gold reconciliation: the per-city rows add up to the overall row
    assert sum(r.customer_count for k, r in rows.items() if k[0] == "city") == overall.customer_count


def test_product_summary(spark):
    df = spark.createDataFrame(
        [("P1", "electronics", "100.00"), ("P2", "electronics", "300.00"), ("P3", "furniture", "50.00")],
        "product_id string, category string, price string",
    ).selectExpr("product_id", "category", "cast(price as decimal(12,2)) as price")
    rows = {(r.summary_level, r.category): r for r in product_summary(df).collect()}
    e = rows[("category", "electronics")]
    assert (e.product_count, float(e.avg_price), float(e.min_price), float(e.max_price)) == (2, 200.0, 100.0, 300.0)
    assert rows[("overall", None)].product_count == 3


def test_chat_analytics(spark):
    ts = datetime(2026, 1, 17, 9, 0)
    df = spark.createDataFrame(
        [
            ("C1", "M1", "user", ts),
            ("C1", "M2", "assistant", ts),
            ("C1", "M3", "user", ts),
            ("C2", "M4", "user", datetime(2026, 1, 18, 8, 0)),
        ],
        "conversation_id string, message_id string, role string, message_timestamp timestamp",
    )
    m = {(r.metric_name, r.dimension): r.metric_value for r in chat_analytics(df).collect()}
    assert m[("total_messages", None)] == 4
    assert m[("distinct_conversations", None)] == 2
    assert m[("user_messages", None)] == 3
    assert m[("assistant_messages", None)] == 1
    assert m[("avg_messages_per_conversation", None)] == 2.0
    assert m[("messages_by_role", "user")] == 3
    assert m[("messages_by_date", "2026-01-17")] == 3
    assert m[("messages_per_conversation", "C2")] == 1
    tops = [k[1] for k in m if k[0] == "top_conversation"]
    assert tops == ["C1"]
