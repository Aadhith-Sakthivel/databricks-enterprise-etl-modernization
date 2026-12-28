"""Bronze: keeps every delivered record as received, tagged with its batch and position."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from etlmod import mainframe
from etlmod.config import PipelineConfig
from etlmod.legacy import copybook
from etlmod.tables import DDL

RELATIONAL = {"customer": "CUSTOMER.csv", "product": "PRODUCT.csv", "fx_rate": "FX_RATE.csv"}
MAINFRAME = {"acctmast": "ACCTMAST", "tranfile": "TRANFILE"}
_AUDIT_COLUMNS = {"batch_id", "source_file", "record_no", "ingested_at"}


class SchemaDriftError(RuntimeError):
    """The source layout changed in a way that has not been approved."""


def _expected_columns(table: str) -> set[str]:
    names = {part.strip().split(" ")[0] for part in DDL["bronze", table].split(",")}
    return names - _AUDIT_COLUMNS


def check_schema(table: str, columns: list[str], cfg: PipelineConfig) -> None:
    expected = _expected_columns(table)
    unknown = set(columns) - expected - set(cfg.allowed_new_columns.get(table, []))
    missing = expected - set(columns)
    if unknown or missing:
        raise SchemaDriftError(f"{table}: unexpected {sorted(unknown)}, missing {sorted(missing)}")


def _replace_batch(df: DataFrame, target: str, batch_id: str) -> None:
    """Atomically swaps this batch's rows, so a rerun never appends them twice."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{batch_id}'")
        .option("mergeSchema", "true")
        .saveAsTable(target)
    )


def _tag(df: DataFrame, batch_id: str) -> DataFrame:
    return df.withColumns({"batch_id": F.lit(batch_id), "ingested_at": F.current_timestamp()})


def _read_relational(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.option("header", True).option("sep", "|").csv(path)
    # Sorting by the whole row gives a repeatable number for a file that has no record number.
    order = F.row_number().over(Window.orderBy(*df.columns))
    return df.withColumns({"source_file": F.lit(path), "record_no": order.cast("bigint")})


def load_batch(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    folder = cfg.batch_path(batch_id)
    for table, file_name in RELATIONAL.items():
        df = _read_relational(spark, f"{folder}/{file_name}")
        check_schema(table, [c for c in df.columns if c not in _AUDIT_COLUMNS], cfg)
        _replace_batch(_tag(df, batch_id), cfg.table("bronze", table), batch_id)

    for table, name in MAINFRAME.items():
        layout = copybook.load(name)
        files = spark.read.format("binaryFile").load(f"{folder}/{name}.dat")
        size = files.select("length").first()[0]
        if size % layout.record_length:
            raise ValueError(f"{name}: {size} bytes is not a whole number of records")
        records = mainframe.split_records(files, layout)
        _replace_batch(_tag(records, batch_id), cfg.table("bronze", table), batch_id)

    _load_control(spark, cfg, batch_id, folder)


def _load_control(spark: SparkSession, cfg: PipelineConfig, batch_id: str, folder: str) -> None:
    item = "struct<records:bigint,amount_total:string>"
    raw = spark.read.text(f"{folder}/CONTROL.json", wholetext=True)
    df = raw.select(F.explode(F.from_json("value", f"map<string,{item}>")).alias("source_name", "c")).select(
        F.lit(batch_id).alias("batch_id"),
        "source_name",
        "c.records",
        F.col("c.amount_total").cast("decimal(18,2)").alias("amount_total"),
    )
    _replace_batch(df, cfg.table("bronze", "control"), batch_id)
