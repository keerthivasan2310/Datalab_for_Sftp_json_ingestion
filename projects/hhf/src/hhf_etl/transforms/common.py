"""Reusable hhf transforms — generic, parameterised by the YAML ``args:``.

Pure DataFrame-in / DataFrame-out functions. Column renames and type casts are
declared in each artifact's ``columns:`` block (they run BEFORE these steps, so
the functions see target column names); dqx rules run AFTER them. Nothing here
names a catalog, schema, path or reads ``spark.conf``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from datalab.framework.registry import transform


@transform("hhf.add_ingestion_metadata")
def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Bronze lineage: ``source_file`` (full path of the file the row came
    from) and ``ingestion_timestamp`` (when the pipeline read it).

    Only valid on FILE frames (``cloud_files`` / ``files`` sources), where the
    hidden ``_metadata`` column exists."""
    return df.withColumn("source_file", F.col("_metadata.file_path")).withColumn(
        "ingestion_timestamp", F.current_timestamp()
    )


def _blank_to_null(col: Column) -> Column:
    return F.when(col == "", F.lit(None)).otherwise(col)


@transform("hhf.trim_strings")
def trim_strings(df: DataFrame, columns: list[str]) -> DataFrame:
    """Trim leading/trailing whitespace; a value that is blank after trimming
    becomes NULL (so required-column rules catch it)."""
    for name in columns:
        df = df.withColumn(name, _blank_to_null(F.trim(F.col(name))))
    return df


@transform("hhf.lowercase")
def lowercase(df: DataFrame, columns: list[str]) -> DataFrame:
    for name in columns:
        df = df.withColumn(name, F.lower(F.col(name)))
    return df


@transform("hhf.normalize_numeric_id")
def normalize_numeric_id(df: DataFrame, columns: list[str]) -> DataFrame:
    """The SFTP extracts write integer ids as floats (``1001.0``). Normalise
    them to the canonical string id (``1001``): trim, drop a trailing
    ``.0…`` fraction, blank → NULL. Non-numeric ids are kept as-is."""
    for name in columns:
        cleaned = F.regexp_replace(F.trim(F.col(name)), r"^(\d+)\.0+$", "$1")
        df = df.withColumn(name, _blank_to_null(cleaned))
    return df


@transform("hhf.coalesce_columns")
def coalesce_columns(df: DataFrame, target: str, columns: list[str]) -> DataFrame:
    """``target`` = first non-NULL of ``columns`` (e.g. a never-NULL CDC
    sequence: ``coalesce(updated_at, created_at, ingestion_timestamp)``)."""
    return df.withColumn(target, F.coalesce(*[F.col(c) for c in columns]))


@transform("hhf.dedupe_latest")
def dedupe_latest(df: DataFrame, keys: list[str], order_by: list[str]) -> DataFrame:
    """BATCH de-duplication: keep the newest row per business key, ordered by
    ``order_by`` (all descending, NULLs last).

    Rows whose key is NULL are NOT collapsed — they pass through untouched so
    the key's ``is_not_null`` rule quarantines every one of them (no silent
    drops). Streaming datasets de-duplicate with AUTO CDC (``target.cdc``)
    instead of this function."""
    null_key = F.lit(False)
    for k in keys:
        null_key = null_key | F.col(k).isNull()
    window = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_by])
    ranked = df.withColumn("__rank", F.when(null_key, F.lit(1)).otherwise(F.row_number().over(window)))
    return ranked.where(F.col("__rank") == 1).drop("__rank")
