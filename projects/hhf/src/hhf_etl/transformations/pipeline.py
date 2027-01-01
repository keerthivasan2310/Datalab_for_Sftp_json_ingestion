"""hhf_etl pipeline entrypoint — the entire domain is config-driven.

Datasets, transforms and dqx quality rules live in config/hhf/ (the bundle
supplies the deployed path as ``datalab.config_dir``); the framework validates
them and registers every SDP dataset. Add a table by editing YAML.
"""

from pyspark.sql import SparkSession

from datalab.config import pipeline_conf
from datalab.framework import generate

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
generate(spark, pipeline_conf(spark, "datalab.config_dir"))
