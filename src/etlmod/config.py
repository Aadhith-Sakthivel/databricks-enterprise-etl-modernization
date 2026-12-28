"""Pipeline configuration."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
LAYERS = ("bronze", "silver", "gold", "ops")


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int
    business_dates: tuple[str, ...]
    customers: int
    accounts: int
    initial_transactions: int
    daily_transactions: int
    history_days: int

    def __post_init__(self) -> None:
        if len(self.business_dates) != 3 or sorted(self.business_dates) != list(self.business_dates):
            raise ValueError("business_dates must hold three ascending dates")
        if self.customers < 100 or self.accounts < 100:
            raise ValueError("customers and accounts must each be at least 100")
        if min(self.initial_transactions, self.daily_transactions) < 200:
            raise ValueError("each batch needs at least 200 transactions")


@dataclass(frozen=True)
class PipelineConfig:
    catalog: str | None
    schema_prefix: str
    landing_path: str
    fx_rounding: str
    generator: GeneratorConfig
    allowed_new_columns: dict[str, list[str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in filter(None, (self.catalog, self.schema_prefix)):
            if not _IDENTIFIER.match(name):
                raise ValueError(f"Unsafe identifier: {name!r}")
        if self.fx_rounding not in ("legacy_truncate", "half_up"):
            raise ValueError(f"Unknown fx_rounding: {self.fx_rounding!r}")

    def schema(self, layer: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"Unknown layer: {layer!r}")
        name = f"{self.schema_prefix}_{layer}"
        return f"{self.catalog}.{name}" if self.catalog else name

    def table(self, layer: str, name: str) -> str:
        return f"{self.schema(layer)}.{name}"

    def batch_path(self, batch_id: str) -> str:
        return f"{self.landing_path}/batch_date={batch_id}"

    def with_overrides(self, **changes) -> PipelineConfig:
        return replace(self, **changes)


def load_config(path: str | Path | None = None) -> PipelineConfig:
    raw = yaml.safe_load(Path(path or ROOT / "conf" / "pipeline.yml").read_text())
    gen = raw.pop("generator")
    gen["business_dates"] = tuple(str(d) for d in gen["business_dates"])
    return PipelineConfig(generator=GeneratorConfig(**gen), **raw)
