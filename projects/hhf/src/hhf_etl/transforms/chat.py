"""Chat gold analytics (silver_chat_messages → gold_chat_analytics)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from datalab.framework.registry import transform

_SCHEMA = "metric_name string, dimension string, metric_value double"


def _metric(df: DataFrame, name: str, value, dimension=None) -> DataFrame:
    dim = F.lit(None).cast("string") if dimension is None else dimension.cast("string")
    return df.select(
        F.lit(name).alias("metric_name"), dim.alias("dimension"), value.cast("double").alias("metric_value")
    )


@transform("hhf.chat_analytics")
def chat_analytics(df: DataFrame) -> DataFrame:
    """Long-format chat metrics — one row per (metric_name, dimension):

    total_messages · distinct_conversations · user_messages ·
    assistant_messages · avg_messages_per_conversation · messages_by_role/<role>
    · messages_by_date/<yyyy-MM-dd> · messages_per_conversation/<conversation_id>
    · top_conversation/<conversation_id> (every conversation tied for the
    highest message count).
    """
    totals = df.agg(
        F.count("*").alias("messages"),
        F.countDistinct("conversation_id").alias("conversations"),
        F.sum(F.when(F.col("role") == "user", 1).otherwise(0)).alias("user_msgs"),
        F.sum(F.when(F.col("role") == "assistant", 1).otherwise(0)).alias("assistant_msgs"),
    )
    per_conv = df.groupBy("conversation_id").agg(F.count("*").alias("n"))
    by_role = df.groupBy("role").agg(F.count("*").alias("n"))
    by_date = df.groupBy(F.to_date("message_timestamp").alias("d")).agg(F.count("*").alias("n"))
    top_n = per_conv.agg(F.max("n").alias("top_n"))
    top = per_conv.join(top_n, per_conv.n == top_n.top_n)

    return (
        _metric(totals, "total_messages", F.col("messages"))
        .unionByName(_metric(totals, "distinct_conversations", F.col("conversations")))
        .unionByName(_metric(totals, "user_messages", F.coalesce(F.col("user_msgs"), F.lit(0))))
        .unionByName(
            _metric(totals, "assistant_messages", F.coalesce(F.col("assistant_msgs"), F.lit(0)))
        )
        .unionByName(
            _metric(
                totals,
                "avg_messages_per_conversation",
                F.round(F.col("messages") / F.nullif(F.col("conversations"), F.lit(0)), 2),
            )
        )
        .unionByName(_metric(by_role, "messages_by_role", F.col("n"), F.col("role")))
        .unionByName(
            _metric(by_date, "messages_by_date", F.col("n"), F.date_format("d", "yyyy-MM-dd"))
        )
        .unionByName(
            _metric(per_conv, "messages_per_conversation", F.col("n"), F.col("conversation_id"))
        )
        .unionByName(_metric(top, "top_conversation", F.col("n"), F.col("conversation_id")))
    )
