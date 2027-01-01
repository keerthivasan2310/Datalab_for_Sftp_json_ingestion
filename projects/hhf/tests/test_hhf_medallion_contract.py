"""End-to-end contract of the hhf domain on the REAL sample files.

The three files under sample_data/landing/ are byte-for-byte copies of the
files in /Volumes/hhf/bronze/raw_files/sftp_demo_user/landing/. Every layer is
run through ``datalab.framework.run_dataset`` — the same loader, column
mapping, transforms and dqx engine the deployed pipeline uses (sources are
read as a batch locally; AUTO CDC is engine-owned and verified on Databricks).
"""

from __future__ import annotations

import pytest
from hhf_testlib import CONFIG_DIR, PARAMS, rule_names, with_rescued_column

from datalab.framework import run_dataset


def _run(spark, layer, dataset, inputs=None):
    return run_dataset(spark, CONFIG_DIR, layer, dataset, params=PARAMS, inputs=inputs)


# --------------------------------------------------------------------------- bronze
@pytest.fixture(scope="module")
def bronze(spark):
    def frame(name):
        return _run(spark, "bronze", name).transformed_df.cache()

    return {
        "chat": with_rescued_column(frame("bronze_chat_messages")),
        "customers": with_rescued_column(frame("bronze_customers")),
        "products": frame("bronze_products"),
    }


def test_bronze_preserves_every_source_record_and_column(bronze):
    assert bronze["chat"].count() == 10
    assert bronze["customers"].count() == 12
    assert bronze["products"].count() == 12
    assert {"conversation_id", "message_id", "user_id", "role", "message", "timestamp"} <= set(
        bronze["chat"].columns
    )
    assert {"customer_id", "customer_name", "email", "city", "created_at", "updated_at"} <= set(
        bronze["customers"].columns
    )
    assert {"product_id", "product_name", "category", "price", "updated_at", "_corrupt_record"} <= set(
        bronze["products"].columns
    )


def test_bronze_keeps_raw_values_untyped(bronze):
    # no business transformation in bronze: ids stay "1001.0", emails untouched
    first = bronze["customers"].orderBy("created_at").first()
    assert first.customer_id == "1001.0"
    assert dict(bronze["customers"].dtypes)["customer_id"] == "string"
    assert bronze["customers"].where("email = 'PRIYA.S@example.com'").count() == 1


def test_bronze_stamps_lineage(bronze):
    for name, df in bronze.items():
        assert {"source_file", "ingestion_timestamp"} <= set(df.columns), name
        assert df.where("source_file IS NULL OR ingestion_timestamp IS NULL").count() == 0, name
    assert bronze["chat"].first().source_file.endswith("chat_initial.json")
    assert bronze["products"].first().source_file.endswith("products_initial.csv")


# --------------------------------------------------------------------------- silver
@pytest.fixture(scope="module")
def silver(spark, bronze):
    return {
        "customers": _run(
            spark, "silver", "silver_customers", {"hhf.bronze.bronze_customers": bronze["customers"]}
        ),
        "products": _run(
            spark, "silver", "silver_products", {"hhf.bronze.bronze_products": bronze["products"]}
        ),
        "chat": _run(
            spark, "silver", "silver_chat_messages", {"hhf.bronze.bronze_chat_messages": bronze["chat"]}
        ),
    }


def test_silver_customers_cleaned(silver):
    res = silver["customers"]
    valid = {r.customer_id: r for r in res.valid_df.collect()}
    assert sorted(valid) == [str(i) for i in range(1001, 1011)]  # "1001.0" → "1001"
    assert valid["1002"].email == "priya.s@example.com"  # trimmed + lower-cased
    assert dict(res.valid_df.dtypes)["created_at"] == "timestamp"
    assert dict(res.valid_df.dtypes)["updated_at"] == "timestamp"
    assert valid["1001"].created_at is not None
    assert {"source_file", "ingestion_timestamp"} <= set(res.valid_df.columns)
    assert "rejection_reason" not in res.valid_df.columns


def test_silver_customers_quarantine_reasons(silver):
    q = silver["customers"].quarantine_df.collect()
    by_name = {r.customer_name: r for r in q}
    assert len(q) == 2
    # customer 1011: blank name AND invalid email → BOTH reasons captured
    r1011 = next(r for r in q if r.customer_id == "1011")
    assert rule_names(r1011) == {"customer_name_is_not_null_and_not_empty", "email_is_valid_email"}
    # the row without a customer_id
    assert rule_names(by_name["Unknown User"]) == {"customer_id_is_not_null_and_not_empty"}
    # rejected rows keep source lineage for traceability
    assert all(r.source_file and r.ingestion_timestamp for r in q)


def test_silver_products_cleaned(silver):
    res = silver["products"]
    valid = {r.product_id: r for r in res.valid_df.collect()}
    assert sorted(valid) == [str(i) for i in range(2001, 2011)]
    assert valid["2001"].category == "electronics"  # trimmed + lower-cased
    assert dict(res.valid_df.dtypes)["price"] == "decimal(12,2)"
    assert float(valid["2001"].price) == 65000.0


def test_silver_products_quarantine_reasons(silver):
    q = {r.product_name: r for r in silver["products"].quarantine_df.collect()}
    assert set(q) == {"Broken Item", "Unknown Product"}
    assert rule_names(q["Broken Item"]) == {"price_is_not_less_than"}  # -25.0
    assert q["Broken Item"].price_raw == "-25.0"  # original value kept as evidence
    assert rule_names(q["Unknown Product"]) == {"product_id_is_not_null_and_not_empty"}


def test_silver_chat_cleaned(silver):
    res = silver["chat"]
    valid = res.valid_df.collect()
    assert len(valid) == 8
    assert {r.role for r in valid} == {"user", "assistant"}
    assert dict(res.valid_df.dtypes)["message_timestamp"] == "timestamp"
    assert all(r.message_timestamp is not None for r in valid)


def test_silver_chat_quarantine_reasons(silver):
    q = {r.message_id: r for r in silver["chat"].quarantine_df.collect()}
    assert set(q) == {"M4001", "M4002"}
    assert rule_names(q["M4001"]) == {"role_is_not_null_and_is_in_list"}  # role 'system'
    # NULL conversation_id AND "not-a-timestamp" → both reasons on one row
    assert rule_names(q["M4002"]) == {
        "conversation_id_is_not_null_and_not_empty",
        "timestamp_raw_is_valid_timestamp",
    }
    assert q["M4002"].timestamp_raw == "not-a-timestamp"


def test_silver_cdc_plans(silver):
    assert "keys=['customer_id']" in silver["customers"].cdc_plan
    assert "keys=['message_id']" in silver["chat"].cdc_plan
    assert silver["products"].cdc_plan is None  # full-load MV, no CDC


# --------------------------------------------------------------------------- gold
@pytest.fixture(scope="module")
def gold(spark, silver):
    def g(name, src, key):
        return _run(spark, "gold", name, {f"hhf.silver.{src}": silver[key].valid_df}).transformed_df

    return {
        "customers": g("gold_customer_summary", "silver_customers", "customers"),
        "products": g("gold_product_summary", "silver_products", "products"),
        "chat": g("gold_chat_analytics", "silver_chat_messages", "chat"),
    }


def test_gold_customer_summary(gold):
    rows = {(r.summary_level, r.city): r for r in gold["customers"].collect()}
    assert rows[("overall", None)].customer_count == 10
    assert rows[("overall", None)].valid_email_count == 10
    assert rows[("city", "Chennai")].customer_count == 2


def test_gold_product_summary(gold):
    rows = {(r.summary_level, r.category): r for r in gold["products"].collect()}
    assert rows[("overall", None)].product_count == 10
    acc = rows[("category", "accessories")]
    assert acc.product_count == 4
    assert float(acc.min_price) == 799.0 and float(acc.max_price) == 4599.0
    assert float(acc.avg_price) == 2449.0  # (799 + 2499 + 1899 + 4599) / 4


def test_gold_chat_analytics(gold):
    m = {(r.metric_name, r.dimension): r.metric_value for r in gold["chat"].collect()}
    assert m[("total_messages", None)] == 8
    assert m[("distinct_conversations", None)] == 3
    assert m[("user_messages", None)] == 4
    assert m[("assistant_messages", None)] == 4
    assert m[("avg_messages_per_conversation", None)] == 2.67
    assert m[("messages_by_date", "2026-01-17")] == 6
    assert m[("messages_by_date", "2026-01-18")] == 2
    assert [k[1] for k in m if k[0] == "top_conversation"] == ["C1001"]
