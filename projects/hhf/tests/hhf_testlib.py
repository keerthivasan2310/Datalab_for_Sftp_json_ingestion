"""Shared constants + helpers for the hhf tests (imported by the test modules;
uniquely named so it cannot collide with another domain's test helpers)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PROJECT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT / "config" / "hhf"
LANDING = PROJECT / "sample_data" / "landing"

PARAMS = {
    "datalab.catalog": "hhf",
    "datalab.bronze_schema": "bronze",
    "datalab.silver_schema": "silver",
    "datalab.gold_schema": "gold",
    # The deployed pipeline reads the whole landing FOLDER; locally each conf
    # points at the sample FILE itself — on Windows, Hadoop cannot list a local
    # directory without winutils, while a single-file read works everywhere.
    "datalab.chat_landing_path": (LANDING / "chat" / "chat_initial.json").as_posix(),
    "datalab.customers_landing_path": (LANDING / "customers" / "customers_initial.csv").as_posix(),
    "datalab.products_landing_path": (LANDING / "products" / "products_initial.csv").as_posix(),
}


def with_rescued_column(df: DataFrame, name: str = "_rescued_data") -> DataFrame:
    """Databricks Auto Loader always adds the rescued-data column when it infers
    a schema; the local batch read does not — add it (NULL) to mirror bronze."""
    return df if name in df.columns else df.withColumn(name, F.lit(None).cast("string"))


def rule_names(row) -> set[str]:
    """Names of every failed rule recorded on a quarantine row."""
    return {r.name for r in (row.rejection_reason or [])}
