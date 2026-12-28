import json
import shutil
from dataclasses import replace

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from etlmod import runner, tables
from etlmod.config import load_config
from etlmod.legacy.generator import LegacySourceGenerator
from etlmod.legacy.reference_job import run_all


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    home = tmp_path_factory.mktemp("spark")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("etlmod-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(home / "warehouse"))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")  # same as serverless
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def small_config():
    cfg = load_config()
    gen = replace(
        cfg.generator, customers=300, accounts=400, initial_transactions=3000, daily_transactions=1000
    )
    return cfg.with_overrides(catalog=None, generator=gen)


@pytest.fixture(scope="session")
def landing(small_config, tmp_path_factory):
    path = tmp_path_factory.mktemp("landing")
    LegacySourceGenerator(small_config.generator, path).run()
    run_all(path, small_config.generator.business_dates)
    return path


@pytest.fixture(scope="session")
def manifest(landing):
    return json.loads((landing / "expected_defects.json").read_text())


@pytest.fixture(scope="session")
def loaded(spark, small_config, landing):
    """Config of a pipeline that has processed all three batches. Treat its tables as read-only."""
    cfg = small_config.with_overrides(schema_prefix="full", landing_path=str(landing))
    runner.run_pipeline(spark, cfg)
    yield cfg
    tables.drop_all(spark, cfg)


@pytest.fixture
def fresh(spark, small_config, landing, tmp_path, request):
    """An empty pipeline with its own copy of the files, for tests that change data."""
    copy = tmp_path / "landing"
    shutil.copytree(landing, copy)
    cfg = small_config.with_overrides(schema_prefix="tmp", landing_path=str(copy))
    tables.create_all(spark, cfg)
    yield cfg
    tables.drop_all(spark, cfg)
