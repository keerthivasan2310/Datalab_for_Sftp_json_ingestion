"""SFTP Demo pipeline entrypoint: datasets come from config/sftp_demo/."""

from pyspark.sql import SparkSession

from datalab.config import pipeline_conf
from datalab.framework import generate

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
generate(spark, pipeline_conf(spark, "datalab.config_dir"))
