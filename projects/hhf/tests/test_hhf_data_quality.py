"""Targeted dqx rule tests — each rule exercised with crafted bronze rows.

Covers: primary-key NULL, required columns, email format, price NULL / zero /
negative / non-numeric, allowed roles, timestamp validity (error for chat,
warn for customers), malformed records (rescued data / corrupt record), and
duplicate handling for the full-load products.
"""

from __future__ import annotations

from datetime import datetime

from hhf_testlib import CONFIG_DIR, PARAMS, rule_names

from datalab.framework import run_dataset

TS = datetime(2026, 1, 20, 10, 0)


def _silver(spark, dataset, bronze_table, rows, ddl):
    df = spark.createDataFrame(rows, ddl)
    return run_dataset(
        spark, CONFIG_DIR, "silver", dataset, params=PARAMS, inputs={f"hhf.bronze.{bronze_table}": df}
    )


# ----------------------------------------------------------------- customers
CUST_DDL = (
    "customer_id string, customer_name string, email string, city string, created_at string, "
    "updated_at string, _rescued_data string, source_file string, ingestion_timestamp timestamp"
)


def test_customer_rules(spark):
    rows = [
        ("2001.0", "Ok", "ok@example.com", "Pune", "2026-01-05T09:15:00Z", "2026-01-05T09:15:00Z", None, "f", TS),
        ("2002.0", "No Mail", None, "Pune", "2026-01-05T09:15:00Z", "2026-01-05T09:15:00Z", None, "f", TS),
        ("2003.0", "Bad TS", "t@example.com", "Pune", "yesterday", "2026-01-05T09:15:00Z", None, "f", TS),
        ("2004.0", "Bad Mail", "bad@", "Pune", "2026-01-05T09:15:00Z", "2026-01-05T09:15:00Z", None, "f", TS),
        ("  ", "Blank Id", "b@example.com", "Pune", "2026-01-05T09:15:00Z", "2026-01-05T09:15:00Z", None, "f", TS),
        ("2005.0", "Broken", "x@example.com", "Pune", "2026-01-05T09:15:00Z", "2026-01-05T09:15:00Z", '{"extra":"1"}', "f", TS),
    ]
    res = _silver(spark, "silver_customers", "bronze_customers", rows, CUST_DDL)
    valid = {r.customer_id: r for r in res.valid_df.collect()}
    # NULL email is allowed (rule filtered on email IS NOT NULL); a bad timestamp
    # is only a WARNING — the customer is kept, the typed value is NULL
    assert set(valid) == {"2001", "2002", "2003"}
    assert valid["2003"].created_at is None and valid["2003"].created_at_raw == "yesterday"
    # CDC ordering column is never NULL, even with a bad timestamp
    assert all(r.change_sequence_ts is not None for r in valid.values())

    q = {r.customer_name: rule_names(r) for r in res.quarantine_df.collect()}
    assert q == {
        "Bad Mail": {"email_is_valid_email"},
        "Blank Id": {"customer_id_is_not_null_and_not_empty"},
        "Broken": {"_rescued_data_is_null"},  # malformed CSV row
    }


# ------------------------------------------------------------------ products
PROD_DDL = (
    "product_id string, product_name string, category string, price string, updated_at string, "
    "_corrupt_record string, source_file string, ingestion_timestamp timestamp"
)


def test_product_price_rules(spark):
    rows = [
        ("3001.0", "Fine", " Tools ", "10.50", "2026-01-05T09:00:00Z", None, "f", TS),
        ("3002.0", "Free", "Tools", "0", "2026-01-05T09:00:00Z", None, "f", TS),
        ("3003.0", "Neg", "Tools", "-1", "2026-01-05T09:00:00Z", None, "f", TS),
        ("3004.0", "NoPrice", "Tools", None, "2026-01-05T09:00:00Z", None, "f", TS),
        ("3005.0", "Text", "Tools", "abc", "2026-01-05T09:00:00Z", None, "f", TS),
        ("3006.0", None, "Tools", "5", "2026-01-05T09:00:00Z", None, "f", TS),
        (None, None, None, None, None, "garbage,line", "f", TS),
    ]
    res = _silver(spark, "silver_products", "bronze_products", rows, PROD_DDL)
    valid = res.valid_df.collect()
    assert [(r.product_id, r.category) for r in valid] == [("3001", "tools")]

    q = {r.price_raw if r.product_id else "corrupt": rule_names(r) for r in res.quarantine_df.collect()}
    assert q["0"] == {"price_is_not_less_than"}
    assert q["-1"] == {"price_is_not_less_than"}
    assert q["abc"] == {"price_is_not_null"}  # non-numeric → try_cast NULL → rejected
    assert q[None] == {"price_is_not_null"}
    assert q["5"] == {"product_name_is_not_null_and_not_empty"}
    assert q["corrupt"] == {
        "_corrupt_record_is_null",
        "product_id_is_not_null_and_not_empty",
        "product_name_is_not_null_and_not_empty",
        "price_is_not_null",
    }


def test_product_duplicates_resolved_latest_wins(spark):
    rows = [
        ("4001.0", "Old Name", "Tools", "10", "2026-01-05T09:00:00Z", None, "f", TS),
        ("4001.0", "New Name", "Tools", "12", "2026-01-06T09:00:00Z", None, "f", TS),
        ("4001", "New Name", "Tools", "12", "2026-01-06T09:00:00Z", None, "g", TS),  # same id after normalising
    ]
    res = _silver(spark, "silver_products", "bronze_products", rows, PROD_DDL)
    valid = res.valid_df.collect()
    assert len(valid) == 1  # one row per product_id; is_unique passes
    assert (valid[0].product_name, float(valid[0].price)) == ("New Name", 12.0)
    assert res.quarantine_df.count() == 0


# ---------------------------------------------------------------------- chat
CHAT_DDL = (
    "conversation_id string, message_id string, user_id bigint, role string, message string, "
    "timestamp string, _rescued_data string, source_file string, ingestion_timestamp timestamp"
)


def test_chat_rules(spark):
    rows = [
        ("C9", "M1", 9, "user", "  hello  ", "2026-01-20T10:00:00Z", None, "f", TS),
        ("C9", "M2", 9, " assistant ", "hi", "2026-01-20T10:00:05Z", None, "f", TS),
        ("C9", "M3", 9, "system", "x", "2026-01-20T10:00:06Z", None, "f", TS),
        ("C9", "M4", 9, None, "x", "2026-01-20T10:00:07Z", None, "f", TS),
        ("C9", None, 9, "user", "x", "2026-01-20T10:00:08Z", None, "f", TS),
        ("C9", "M6", 9, "user", "x", None, None, "f", TS),
        ("C9", "M7", 9, "user", "x", "2026-01-20T10:00:09Z", '{"bad":"field"}', "f", TS),
    ]
    res = _silver(spark, "silver_chat_messages", "bronze_chat_messages", rows, CHAT_DDL)
    valid = {r.message_id: r for r in res.valid_df.collect()}
    assert set(valid) == {"M1", "M2"}
    assert valid["M1"].message == "hello"  # trimmed
    assert valid["M2"].role == "assistant"  # trimmed before the allowed-role check

    q = {r.message_id: rule_names(r) for r in res.quarantine_df.collect()}
    assert q["M3"] == {"role_is_not_null_and_is_in_list"}
    assert q["M4"] == {"role_is_not_null_and_is_in_list"}
    assert q[None] == {"message_id_is_not_null_and_not_empty"}
    assert q["M6"] == {"timestamp_raw_is_not_null"}
    assert q["M7"] == {"_rescued_data_is_null"}  # malformed JSON record


def test_rejection_reason_carries_evidence(spark):
    rows = [("C9", "M3", 9, "system", "x", "2026-01-20T10:00:06Z", None, "s3://x/f.json", TS)]
    res = _silver(spark, "silver_chat_messages", "bronze_chat_messages", rows, CHAT_DDL)
    row = res.quarantine_df.first()
    reason = row.rejection_reason[0]
    assert reason.name == "role_is_not_null_and_is_in_list"
    assert reason.message  # human-readable explanation from dqx
    assert row.source_file == "s3://x/f.json" and row.ingestion_timestamp == TS
