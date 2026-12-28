"""Plain-Python EBCDIC and COMP-3 codec, used to write and independently read the files."""

from __future__ import annotations

from decimal import Decimal

from etlmod.legacy.copybook import Layout

CODEPAGE = "cp037"


def pack(value: Decimal, precision: int, scale: int) -> bytes:
    unscaled = int(value.scaleb(scale))
    digits = str(abs(unscaled)).rjust(precision, "0")
    if len(digits) > precision:
        raise ValueError(f"{value} does not fit S9({precision - scale})V9({scale})")
    if precision % 2 == 0:
        digits = "0" + digits
    return bytes.fromhex(digits + ("D" if unscaled < 0 else "C"))


def unpack(raw: bytes, scale: int) -> Decimal | None:
    """Returns None when the bytes are not a valid packed decimal."""
    text = raw.hex().upper()
    digits, sign = text[:-1], text[-1]
    if not digits.isdigit() or sign not in "CDF":
        return None
    value = Decimal(int(digits)).scaleb(-scale)
    return -value if sign == "D" else value


def encode_record(layout: Layout, row: dict) -> bytes:
    out = bytearray()
    for f in layout.fields:
        value = row.get(f.name, "")
        if f.packed:
            # Raw bytes pass through so the generator can plant corrupt amounts.
            out += value if isinstance(value, bytes) else pack(value, f.precision, f.scale)
        else:
            encoded = str(value).ljust(f.length).encode(CODEPAGE)
            if len(encoded) != f.length:
                raise ValueError(f"{f.name}={value!r} is longer than {f.length}")
            out += encoded
    return bytes(out)


def decode_file(layout: Layout, content: bytes) -> list[dict]:
    size = layout.record_length
    if len(content) % size:
        raise ValueError("File length is not a multiple of the record length")
    rows = []
    for start in range(0, len(content), size):
        row = {}
        for f in layout.data_fields:
            raw = content[start + f.offset : start + f.offset + f.length]
            row[f.name] = unpack(raw, f.scale) if f.packed else raw.decode(CODEPAGE).strip()
        rows.append(row)
    return rows
