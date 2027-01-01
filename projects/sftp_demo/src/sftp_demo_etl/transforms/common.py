from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from datalab.framework.registry import transform


@transform("sftp_demo.add_ingestion_metadata")
def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingestion_timestamp", F.current_timestamp())
    )


@transform("sftp_demo.add_customer_metadata")
def add_customer_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_file_time", F.col("_metadata.file_modification_time"))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingestion_timestamp", F.current_timestamp())
    )


@transform("sftp_demo.trim_strings")
def trim_strings(df: DataFrame, columns: list[str]) -> DataFrame:
    for column in columns:
        df = df.withColumn(column, F.trim(F.col(column)))
    return df


@transform("sftp_demo.normalize_numeric_id")
def normalize_numeric_id(df: DataFrame, columns: list[str]) -> DataFrame:
    for column in columns:
        df = df.withColumn(
            column,
            F.regexp_replace(F.trim(F.col(column)), r"\.0+$", ""),
        )
    return df
    
@transform("sftp_demo.lowercase")
def lowercase(df: DataFrame, columns: list[str]) -> DataFrame:
    for column in columns:
        df = df.withColumn(column, F.lower(F.col(column)))
    return df


@transform("sftp_demo.coalesce_columns")
def coalesce_columns(
    df: DataFrame,
    target: str,
    columns: list[str],
) -> DataFrame:
    return df.withColumn(
        target,
        F.coalesce(*[F.col(column) for column in columns]),
    )


@transform("sftp_demo.customer_order_summary")
def customer_order_summary(df: DataFrame) -> DataFrame:
    return df.groupBy("customer_id").agg(
        F.count("*").alias("order_count"),
        F.sum("amount").alias("total_order_amount"),
        F.round(F.avg("amount"), 2).alias("avg_order_amount"),
    )


@transform("sftp_demo.city_sales_summary")
def city_sales_summary(df: DataFrame) -> DataFrame:
    # Orders are joined to customers for the city. The unqualified name resolves
    # in the pipeline's default schema, which is the silver schema.
    cities = (
        df.sparkSession.read.table("silver_customers")
        .where(F.col("__END_AT").isNull())  # current version only (SCD2)
        .select("customer_id", "city")
    )
    return (
        df.select("customer_id", "amount")
        .join(cities, on="customer_id", how="left")
        .groupBy("city")
        .agg(
            F.sum("amount").alias("total_sales_amount"),
            F.count("*").alias("order_count"),
            F.countDistinct("customer_id").alias("distinct_customers"),
        )
    )


@transform("sftp_demo.reconciliation")
def reconciliation(
    df: DataFrame,  # bronze_orders
    bronze_customers: str,
    silver_orders: str,
    silver_customers: str,
    quarantine_orders: str,
    quarantine_customers: str,
    gold_customer: str,
    gold_city: str,
) -> DataFrame:
    # Lazy DataFrames only: pipeline query functions must not run count/collect.
    spark = df.sparkSession
    read = spark.read.table

    def key(frame, column):
        value = F.regexp_replace(F.trim(F.col(column)), r"\.0+$", "")
        return frame.select(value.alias("k"))

    def agg(frame, expr):
        return frame.agg(F.coalesce(expr, F.lit(0)).cast("double").alias("v"))

    def missing(source, column, valid, rejected):
        # Source keys found in neither silver nor quarantine
        found = key(valid, column).union(key(rejected, column))
        return agg(key(source, column).subtract(found), F.count("*"))

    def duplicates(frame, column):
        return agg(frame, F.count("*") - F.countDistinct(column))

    orders = read(silver_orders)
    current = read(silver_customers).where(F.col("__END_AT").isNull())
    zero = spark.range(1).select(F.lit(0.0).alias("v"))
    amount = agg(orders, F.sum("amount"))
    count = agg(orders, F.count("*"))

    checks = [
        ("bronze_to_silver_orders_missing_keys", zero,
         missing(df, "order_id", orders, read(quarantine_orders))),
        ("bronze_to_silver_customers_missing_keys", zero,
         missing(read(bronze_customers), "customer_id", current, read(quarantine_customers))),
        ("silver_orders_duplicate_keys", zero, duplicates(orders, "order_id")),
        ("silver_customers_duplicate_current", zero, duplicates(current, "customer_id")),
        ("gold_customer_amount", amount,
         agg(read(gold_customer), F.sum("total_order_amount"))),
        ("gold_customer_orders", count,
         agg(read(gold_customer), F.sum("order_count"))),
        ("gold_city_amount", amount,
         agg(read(gold_city), F.sum("total_sales_amount"))),
        ("gold_city_orders", count,
         agg(read(gold_city), F.sum("order_count"))),
    ]

    result = None
    for name, expected, actual in checks:
        row = (
            expected.withColumnRenamed("v", "expected")
            .crossJoin(actual.withColumnRenamed("v", "actual"))
            .select(
                F.lit(name).alias("check_name"),
                "expected",
                "actual",
                F.when(F.col("expected") == F.col("actual"), "PASS")
                .otherwise("FAIL")
                .alias("status"),
            )
        )
        result = row if result is None else result.unionByName(row)
    return result
