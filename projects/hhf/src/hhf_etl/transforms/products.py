"""Product gold aggregation (silver_products → gold_product_summary)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from datalab.framework.registry import transform


def _price_metrics() -> list:
    return [
        F.count("*").alias("product_count"),
        F.round(F.avg("price"), 2).cast("decimal(12,2)").alias("avg_price"),
        F.min("price").alias("min_price"),
        F.max("price").alias("max_price"),
    ]


@transform("hhf.product_summary")
def product_summary(df: DataFrame) -> DataFrame:
    """One ``overall`` row (``category`` NULL) plus one row per category.
    The source has no quantity column, so no stock value is computed."""
    overall = df.agg(*_price_metrics()).select(
        F.lit("overall").alias("summary_level"), F.lit(None).cast("string").alias("category"), "*"
    )
    by_category = (
        df.groupBy("category")
        .agg(*_price_metrics())
        .select(F.lit("category").alias("summary_level"), "*")
    )
    return overall.unionByName(by_category)
