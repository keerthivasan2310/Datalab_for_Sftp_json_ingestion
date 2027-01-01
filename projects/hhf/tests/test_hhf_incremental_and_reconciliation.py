"""Incremental-batch behaviour and layer-to-layer reconciliation.

What is verified LOCALLY (framework code path, real sample data):
  * Bronze → Silver reconciliation: every bronze row is either a valid silver
    candidate or a quarantined row — nothing is silently dropped.
  * Incremental customer/chat batches (sample_data/incremental/) split into
    valid + quarantine correctly, and the CDC ordering column ranks a newer
    update above the original row (the input AUTO CDC needs to apply it).
  * Silver → Gold aggregation reconciliation.

What is NOT verifiable locally: the AUTO CDC merge itself (engine-owned,
Databricks-only). It is verified on the dev pipeline with
projects/hhf/sql/validation.sql (see README "Validation results").
"""

from __future__ import annotations

from hhf_testlib import CONFIG_DIR, PARAMS, PROJECT, with_rescued_column

from datalab.framework import run_dataset

INCR = PROJECT / "sample_data" / "incremental"


def _run(spark, layer, dataset, params=None, inputs=None):
    return run_dataset(spark, CONFIG_DIR, layer, dataset, params=params or PARAMS, inputs=inputs)


def _bronze(spark, dataset, conf_key=None, path=None):
    params = dict(PARAMS)
    if conf_key:
        params[conf_key] = path.as_posix()
    return with_rescued_column(_run(spark, "bronze", dataset, params=params).transformed_df)


def test_bronze_to_silver_reconciliation_initial_load(spark):
    pairs = [
        ("bronze_customers", "silver_customers"),
        ("bronze_chat_messages", "silver_chat_messages"),
    ]
    for bronze_name, silver_name in pairs:
        bronze = _bronze(spark, bronze_name).cache()
        res = _run(spark, "silver", silver_name, inputs={f"hhf.bronze.{bronze_name}": bronze})
        valid, quarantined = res.valid_df.count(), res.quarantine_df.count()
        # source records = valid + invalid (streaming silver keeps every valid
        # row for AUTO CDC to merge; duplicates collapse in the CDC target)
        assert bronze.count() == valid + quarantined, silver_name

    bronze = _run(spark, "bronze", "bronze_products").transformed_df.cache()
    res = _run(spark, "silver", "silver_products", inputs={"hhf.bronze.bronze_products": bronze})
    deduped_away = bronze.count() - res.transformed_df.count()
    # batch silver de-duplicates BEFORE dqx: bronze = valid + quarantine + duplicates removed
    assert bronze.count() == res.valid_df.count() + res.quarantine_df.count() + deduped_away
    assert deduped_away == 0  # the initial file has no duplicate product_id


def test_incremental_customers_batch(spark):
    path = INCR / "customers" / "customers_incremental_001.csv"
    bronze = _bronze(spark, "bronze_customers", "datalab.customers_landing_path", path).cache()
    res = _run(spark, "silver", "silver_customers", inputs={"hhf.bronze.bronze_customers": bronze})
    valid = res.valid_df.collect()
    assert bronze.count() == len(valid) + res.quarantine_df.count()

    by_id: dict[str, list] = {}
    for r in valid:
        by_id.setdefault(r.customer_id, []).append(r)
    # 1002 is an UPDATE of an existing customer (newer updated_at, new city)
    assert by_id["1002"][0].city == "Mysuru"
    # 1001 is re-delivered unchanged (duplicate): same key + same sequence →
    # AUTO CDC keeps ONE row for it
    assert len(by_id["1001"]) == 1
    # 1011 and 1012 are NEW customers
    assert {"1011", "1012"} <= set(by_id)
    # a late-arriving, OLDER version of 1004 carries an older sequence value,
    # so AUTO CDC will NOT let it overwrite the current row
    initial_1004 = datetime_of("2026-01-08T08:20:00Z")
    assert by_id["1004"][0].change_sequence_ts < initial_1004
    # one invalid email in the batch → quarantined, not loaded
    assert {r.customer_id for r in res.quarantine_df.collect()} == {"1013"}


def test_incremental_chat_batch(spark):
    path = INCR / "chat" / "chat_incremental_001.json"
    bronze = _bronze(spark, "bronze_chat_messages", "datalab.chat_landing_path", path).cache()
    res = _run(spark, "silver", "silver_chat_messages", inputs={"hhf.bronze.bronze_chat_messages": bronze})
    valid_ids = sorted(r.message_id for r in res.valid_df.collect())
    # M1004 re-delivered (duplicate → same row after CDC), M2003/M5001/M5002 new
    assert valid_ids == ["M1004", "M2003", "M5001", "M5002"]
    assert {r.message_id for r in res.quarantine_df.collect()} == {"M5003"}  # role 'system'


def test_products_full_reload_reflects_latest_file(spark):
    # The second full extract drops product 2010, changes 2002's price and adds
    # 2012 — silver (an MV over the reloaded bronze) mirrors it exactly.
    path = INCR / "products" / "products_full_002.csv"
    params = {**PARAMS, "datalab.products_landing_path": path.as_posix()}
    bronze = _run(spark, "bronze", "bronze_products", params=params).transformed_df
    res = _run(spark, "silver", "silver_products", inputs={"hhf.bronze.bronze_products": bronze})
    valid = {r.product_id: r for r in res.valid_df.collect()}
    assert "2010" not in valid
    assert float(valid["2002"].price) == 849.0
    assert "2012" in valid


def test_silver_to_gold_reconciliation(spark):
    bronze = _bronze(spark, "bronze_customers")
    silver = _run(spark, "silver", "silver_customers", inputs={"hhf.bronze.bronze_customers": bronze}).valid_df
    gold = _run(spark, "gold", "gold_customer_summary", inputs={"hhf.silver.silver_customers": silver})
    rows = gold.transformed_df.collect()
    overall = next(r for r in rows if r.summary_level == "overall")
    assert overall.customer_count == silver.count()
    assert sum(r.customer_count for r in rows if r.summary_level == "city") == overall.customer_count

    pb = _run(spark, "bronze", "bronze_products").transformed_df
    ps = _run(spark, "silver", "silver_products", inputs={"hhf.bronze.bronze_products": pb}).valid_df
    pg = _run(spark, "gold", "gold_product_summary", inputs={"hhf.silver.silver_products": ps})
    prow = pg.transformed_df.collect()
    assert next(r for r in prow if r.summary_level == "overall").product_count == ps.count()
    assert sum(r.product_count for r in prow if r.summary_level == "category") == ps.count()


def datetime_of(iso: str):
    from datetime import datetime

    return datetime.fromisoformat(iso.replace("Z", "+00:00")).replace(tzinfo=None)
