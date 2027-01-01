"""Generated-graph contract of the hhf pipeline (capture_graph — no Databricks).

Pins every dataset/flow the YAML tree creates, their kinds, and therefore the
load strategy per dataset: chat + customers are STREAMING (Auto Loader →
incremental), products is a MATERIALIZED VIEW (full reload), silver chat +
customers upsert via AUTO CDC, and each silver table has its quarantine.
"""

import pytest
from hhf_testlib import CONFIG_DIR, PARAMS

from datalab.framework import plan
from datalab.framework.devtools import capture_graph


@pytest.fixture()
def captured(spark):
    for key, value in PARAMS.items():
        spark.conf.set(key, value)
    return capture_graph(spark, CONFIG_DIR)


def test_hhf_graph_outputs_and_kinds(captured):
    kinds = {name: kind for kind, name in captured if kind != "Flow"}
    expected = {
        # bronze: incremental (streaming) vs full load (MV)
        "hhf.bronze.bronze_chat_messages": "StreamingTable",
        "hhf.bronze.bronze_customers": "StreamingTable",
        "hhf.bronze.bronze_products": "MaterializedView",
        # silver: CDC streaming tables + full-load MV, each with a quarantine
        "hhf.silver.silver_chat_messages": "StreamingTable",
        "hhf.silver.silver_customers": "StreamingTable",
        "hhf.silver.silver_products": "MaterializedView",
        "hhf.silver.quarantine_chat_messages": "StreamingTable",
        "hhf.silver.quarantine_customers": "StreamingTable",
        "hhf.silver.quarantine_products": "MaterializedView",
        "hhf.silver.silver_products_dq_summary": "MaterializedView",
        "silver_chat_messages__cdc_flow": "auto_cdc_flow",
        "silver_customers__cdc_flow": "auto_cdc_flow",
        # gold
        "hhf.gold.gold_customer_summary": "MaterializedView",
        "hhf.gold.gold_product_summary": "MaterializedView",
        "hhf.gold.gold_chat_analytics": "MaterializedView",
    }
    for name, kind in expected.items():
        assert kinds.get(name) == kind, name


def test_hhf_graph_has_dq_gate_views(captured):
    names = {name for _, name in captured}
    for ds in ("silver_chat_messages", "silver_customers", "silver_products"):
        assert {f"{ds}__input", f"{ds}__valid"} <= names, ds


def test_hhf_plan_needs_no_spark():
    out = plan(CONFIG_DIR)
    for name in ("quarantine_customers", "quarantine_products", "quarantine_chat_messages"):
        assert name in out
    assert "hhf.dedupe_latest" in out
