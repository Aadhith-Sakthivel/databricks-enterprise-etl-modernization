"""Transformations tested one at a time on tiny inputs."""

import random
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from etlmod import bronze, mainframe, quality, scd2, silver
from etlmod.legacy import codec, copybook


def test_spark_decoder_agrees_with_python_decoder(spark, landing, small_config):
    path = landing / f"batch_date={small_config.generator.business_dates[0]}" / "TRANFILE.dat"
    layout = copybook.load("TRANFILE")
    files = spark.read.format("binaryFile").load(str(path))
    decoded = mainframe.decode_records(mainframe.split_records(files, layout), layout)
    names = [f.name for f in layout.data_fields]
    actual = [tuple(r) for r in decoded.orderBy("record_no").select(*names).collect()]
    expected = [tuple(row[n] for n in names) for row in codec.decode_file(layout, path.read_bytes())]
    assert actual == expected


def test_packed_decimal_edge_values(spark):
    rng = random.Random(1)
    values = [Decimal(rng.randint(-(10**13) + 1, 10**13 - 1)).scaleb(-2) for _ in range(200)]
    rows = [(bytearray(codec.pack(v, 13, 2)), v) for v in values] + [(bytearray(b"\xff" * 7), None)]
    df = spark.createDataFrame(rows, "raw BINARY, expected DECIMAL(13,2)")
    wrong = df.where(~mainframe.packed_decimal(F.col("raw"), 13, 2).eqNullSafe(F.col("expected")))
    assert wrong.count() == 0


def test_rules_separate_rejects_from_warnings(spark):
    rows = [("C000000001", "A", "a@b.com", "SG"), ("bad", "", "nope", None)]
    df = spark.createDataFrame(rows, "customer_id STRING, full_name STRING, email STRING, country STRING")
    df = df.withColumn("source_updated_at", F.current_timestamp())
    good, bad = quality.apply_rules(df, quality.CUSTOMER_RULES).orderBy("customer_id").collect()
    assert (good.failed_rules, good.dq_warnings) == ([], [])
    assert bad.failed_rules == ["CUSTOMER_ID_FORMAT", "NAME_PRESENT", "COUNTRY_KNOWN"]
    assert bad.dq_warnings == ["EMAIL_FORMAT"]


@pytest.mark.parametrize(("rounding", "expected"), [("legacy_truncate", "-1.00"), ("half_up", "-1.01")])
def test_usd_rounding_modes(spark, rounding, expected):
    df = spark.createDataFrame(
        [(Decimal("1.35"), Decimal("0.745000"), "D")],
        "amount DECIMAL(11,2), usd_rate DECIMAL(12,6), dr_cr_ind STRING",
    )
    # 1.35 * 0.745 = 1.00575
    assert df.select(silver.usd_amount(rounding)).first()[0] == Decimal(expected)


def test_row_hash_does_not_confuse_nulls_and_boundaries(spark):
    rows = [("ab", "c"), ("a", "bc"), ("abc", None), ("abc", "")]
    df = spark.createDataFrame(rows, "x STRING, y STRING")
    assert df.select(scd2.row_hash(("x", "y"))).distinct().count() == 4


def test_schema_drift_is_only_allowed_when_approved(small_config):
    base = ["customer_id", "full_name", "email", "country", "segment", "updated_at"]
    bronze.check_schema("customer", base + ["preferred_channel"], small_config)
    with pytest.raises(bronze.SchemaDriftError, match="tax_id"):
        bronze.check_schema("customer", base + ["tax_id"], small_config)
    with pytest.raises(bronze.SchemaDriftError, match="segment"):
        bronze.check_schema("customer", [c for c in base if c != "segment"], small_config)
