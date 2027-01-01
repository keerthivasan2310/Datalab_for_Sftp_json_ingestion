"""Customer gold aggregation (silver_customers → gold_customer_summary)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from datalab.framework.registry import transform


def _customer_metrics() -> list:
    return [
        F.count("*").alias("customer_count"),
        # silver already quarantines non-NULL emails that fail the format rule,
        # so every non-NULL email in silver is a valid one.
        F.count("email").alias("valid_email_count"),
        F.countDistinct("email").alias("distinct_email_count"),
        F.min("created_at").alias("first_created_at"),
        F.max("created_at").alias("last_created_at"),
        F.max("updated_at").alias("last_updated_at"),
    ]


@transform("hhf.customer_summary")
def customer_summary(df: DataFrame) -> DataFrame:
    """One row for the whole customer base (``summary_level = 'overall'``,
    ``city`` NULL) plus one row per city (``summary_level = 'city'``).
    The source has no customer-status column, so there is no status grouping."""
    overall = df.agg(*_customer_metrics()).select(
        F.lit("overall").alias("summary_level"), F.lit(None).cast("string").alias("city"), "*"
    )
    by_city = (
        df.groupBy("city")
        .agg(*_customer_metrics())
        .select(F.lit("city").alias("summary_level"), "*")
    )
    return overall.unionByName(by_city)
