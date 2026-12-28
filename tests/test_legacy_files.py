"""Copybook, codec, generator and configuration tests. No Spark needed."""

import json
from dataclasses import replace
from decimal import Decimal

import pytest

from etlmod.config import load_config
from etlmod.legacy import codec, copybook
from etlmod.legacy.generator import LegacySourceGenerator


@pytest.mark.parametrize(("name", "length"), [("TRANFILE", 80), ("ACCTMAST", 60)])
def test_copybook_record_length(name, length):
    assert copybook.load(name).record_length == length


def test_copybook_rejects_unsupported_syntax():
    with pytest.raises(ValueError, match="Unsupported"):
        copybook.parse("           05  AMOUNT   PIC S9(4) COMP.")


@pytest.mark.parametrize("value", ["0.00", "1.23", "-1.23", "999999999.99", "-999999999.99"])
def test_packed_decimal_round_trip(value):
    assert codec.unpack(codec.pack(Decimal(value), 11, 2), 2) == Decimal(value)


def test_packed_decimal_known_bytes():
    assert codec.pack(Decimal("-123.45"), 5, 2).hex() == "12345d"


def test_packed_decimal_detects_overflow_and_corruption():
    with pytest.raises(ValueError):
        codec.pack(Decimal("1000.00"), 5, 2)
    assert codec.unpack(bytes.fromhex("ABCDEF"), 2) is None


def test_generator_is_deterministic(small_config, landing, tmp_path):
    LegacySourceGenerator(small_config.generator, tmp_path).run()
    for path in tmp_path.rglob("*"):
        if path.is_file():
            assert path.read_bytes() == (landing / path.relative_to(tmp_path)).read_bytes(), path.name


def test_control_file_matches_file_size(landing, small_config):
    folder = landing / f"batch_date={small_config.generator.business_dates[0]}"
    control = json.loads((folder / "CONTROL.json").read_text())
    assert (folder / "TRANFILE.dat").stat().st_size == control["TRANFILE"]["records"] * 80


def test_config_rejects_unsafe_values():
    cfg = load_config()
    with pytest.raises(ValueError, match="Unsafe"):
        cfg.with_overrides(schema_prefix="x; DROP SCHEMA y")
    with pytest.raises(ValueError, match="fx_rounding"):
        cfg.with_overrides(fx_rounding="whatever")
    with pytest.raises(ValueError, match="200"):
        replace(cfg.generator, daily_transactions=5)
