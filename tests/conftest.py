import os
import sys

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark_session(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (SparkSession.builder.master("local[2]").appName("banking-lakehouse-tests")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false")
               .config("spark.databricks.delta.snapshotPartitions", "1")   # default 50: slow on small tables
               .config("spark.sql.warehouse.dir", "file:///" + warehouse.as_posix().lstrip("/"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture(params=["true", "false"], ids=["ansi", "no-ansi"])
def spark(spark_session, request):
    """Each test runs with ANSI mode on and off."""
    spark_session.conf.set("spark.sql.ansi.enabled", request.param)
    return spark_session


@pytest.fixture
def ansi_spark(spark_session):
    """For the slower Delta tests: ANSI mode only, the default on Databricks."""
    spark_session.conf.set("spark.sql.ansi.enabled", "true")
    return spark_session
