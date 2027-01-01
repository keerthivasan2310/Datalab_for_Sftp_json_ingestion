"""Local SparkSession + shared helpers for the hhf domain tests.

Self-contained so the projects/hhf/ tree runs with nothing but the installed framework + this folder.

Windows note: run with ``TZ=UTC`` (dqx stamps a static 1970 run_time that
CPython's ``time.mktime`` rejects on Windows in time zones east of UTC). CI
(Linux, UTC) needs nothing.
"""

from __future__ import annotations

import os
import sys

import pytest
from pyspark.sql import SparkSession

# Spark must start Python workers with THIS interpreter (on Windows the default
# `python` can resolve to the Store alias → "Python worker failed to connect back").
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("hhf-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
