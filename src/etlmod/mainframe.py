"""Decodes fixed-length EBCDIC records with native Spark expressions (no Python UDFs)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from etlmod.legacy.codec import CODEPAGE
from etlmod.legacy.copybook import Layout

# Spark has no EBCDIC charset. Reading the bytes as Latin-1 keeps every byte as one character,
# which can then be mapped to the printable ASCII character that cp037 assigns to that byte.
_ASCII = "".join(chr(c) for c in range(32, 127))
_AS_LATIN1 = _ASCII.encode(CODEPAGE).decode("latin-1")


def ebcdic(raw: Column) -> Column:
    return F.trim(F.translate(F.decode(raw, "ISO-8859-1"), _AS_LATIN1, _ASCII))


def packed_decimal(raw: Column, precision: int, scale: int) -> Column:
    """COMP-3 holds two digits per byte with the sign in the last half-byte. Bad bytes give NULL."""
    digits = F.hex(raw)
    unscaled = F.regexp_extract(digits, r"^(\d+)[CDF]$", 1)
    sign = F.when(digits.endswith("D"), F.lit(-1)).otherwise(F.lit(1))
    number = F.when(unscaled != "", unscaled).cast("decimal(38,0)")
    value = number * sign / F.lit(10**scale).cast("decimal(10,0)")
    return value.cast(f"decimal({precision},{scale})")


def split_records(files: DataFrame, layout: Layout) -> DataFrame:
    """Turns one row per file (binaryFile) into one row per record."""
    size = layout.record_length
    count = F.floor(F.length("content") / size).cast("int")
    records = F.transform(
        F.sequence(F.lit(0), count - 1),
        lambda i: F.struct(
            (i + 1).cast("bigint").alias("record_no"),
            F.substring(F.col("content"), i * size + 1, F.lit(size)).alias("raw_record"),
        ),
    )
    return (
        files.where(count > 0)
        .select(F.col("path").alias("source_file"), F.explode(records).alias("r"))
        .select("r.raw_record", "source_file", "r.record_no")
    )


def decode_records(df: DataFrame, layout: Layout) -> DataFrame:
    columns = []
    for f in layout.data_fields:
        raw = F.substring(F.col("raw_record"), f.offset + 1, f.length)
        value = packed_decimal(raw, f.precision, f.scale) if f.packed else ebcdic(raw)
        columns.append(value.alias(f.name))
    return df.select(*columns, *[c for c in df.columns if c != "raw_record"])
