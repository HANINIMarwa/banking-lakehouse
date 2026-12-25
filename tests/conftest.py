import os
import sys

import pytest
from pyspark.sql import SparkSession

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark_session():
    session = (SparkSession.builder.master("local[2]").appName("banking-lakehouse-tests")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture(params=["true", "false"], ids=["ansi", "no-ansi"])
def spark(spark_session, request):
    """Each test runs with ANSI mode on and off."""
    spark_session.conf.set("spark.sql.ansi.enabled", request.param)
    return spark_session
