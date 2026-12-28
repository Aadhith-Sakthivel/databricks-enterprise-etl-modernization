"""Reads the subset of COBOL copybook syntax used by this project.

Supported: elementary fields with PIC X(n), PIC 9(n) and signed COMP-3 decimals.
The same layout drives the file generator, the legacy reference job and the Spark decoder.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from etlmod.config import ROOT

_FIELD = re.compile(
    r"^\s*\d{2}\s+(?P<name>[A-Z0-9-]+)\s+PIC\s+"
    r"(?:(?P<kind>[X9])\((?P<len>\d+)\)"
    r"|S9\((?P<int>\d+)\)V(?P<dec>9+)\s+(?P<comp>COMP-3))\.\s*$"
)


@dataclass(frozen=True)
class Field:
    name: str
    offset: int  # zero-based byte offset
    length: int  # bytes on file
    packed: bool = False
    precision: int = 0
    scale: int = 0


@dataclass(frozen=True)
class Layout:
    fields: tuple[Field, ...]

    @property
    def record_length(self) -> int:
        return sum(f.length for f in self.fields)

    @property
    def data_fields(self) -> tuple[Field, ...]:
        return tuple(f for f in self.fields if f.name != "filler")


def parse(text: str) -> Layout:
    fields: list[Field] = []
    offset = 0
    for line in text.splitlines():
        if " PIC " not in line or line.lstrip().startswith("*"):
            continue
        match = _FIELD.match(line)
        if not match:
            raise ValueError(f"Unsupported copybook line: {line.strip()}")
        name = match["name"].lower().replace("-", "_")
        if match["comp"]:
            scale = len(match["dec"])
            precision = int(match["int"]) + scale
            item = Field(name, offset, precision // 2 + 1, True, precision, scale)
        else:
            item = Field(name, offset, int(match["len"]))
        fields.append(item)
        offset += item.length
    if not fields:
        raise ValueError("Copybook has no fields")
    return Layout(tuple(fields))


def load(name: str, folder: Path | None = None) -> Layout:
    return parse(((folder or ROOT / "copybooks") / f"{name}.cpy").read_text())
