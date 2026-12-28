"""Generates deterministic, fully synthetic legacy source files with known defects.

Each batch folder holds relational extracts (pipe-delimited CSV), mainframe files
(fixed-length EBCDIC) and a control file. A separate manifest records what was planted.
The pipeline never reads the manifest; only the tests do.
"""

from __future__ import annotations

import csv
import json
import random
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from etlmod.config import GeneratorConfig
from etlmod.legacy import codec, copybook

COUNTRIES = ("SG", "AE", "DE", "NL", "IE")
SEGMENTS = ("RETAIL", "PRIORITY", "SME")
BRANCHES = ("SG01", "SG02", "AE01", "DE01", "NL01", "IE01")
CHANNELS = ("ATM", "MOB", "WEB", "BRN")
TXN_CODES = ("POS", "TRF", "SAL", "FEE", "WDL")
FX = {"USD": "1.000000", "SGD": "0.745000", "AED": "0.272300", "EUR": "1.085000"}
PRODUCTS = (
    ("SAV1", "Everyday Savings", "SAVINGS"),
    ("SAV2", "High Yield Savings", "SAVINGS"),
    ("CUR1", "Current Account", "CURRENT"),
    ("CUR2", "Business Current", "CURRENT"),
    ("CRD1", "Credit Card", "CARD"),
)
FIRST = ("Alex", "Sam", "Noor", "Wei", "Mia", "Jonas", "Lena", "Omar", "Tara", "Finn")
LAST = ("Tan", "Khan", "Meyer", "de Vries", "Murphy", "Lim", "Haddad", "Schmidt", "Kelly", "Bakker")
CORRUPT_AMOUNT = bytes.fromhex("ABCDEF123456")


class LegacySourceGenerator:
    def __init__(self, cfg: GeneratorConfig, out_dir: str | Path):
        self.cfg = cfg
        self.out = Path(out_dir)
        self.rng = random.Random(cfg.seed)
        self.dates = [date.fromisoformat(d) for d in cfg.business_dates]
        self.customers: dict[str, dict] = {}
        self.accounts: list[str] = []
        self.next_txn = 1
        self.previous_good: list[dict] = []
        self.manifest: dict[str, dict] = {}

    # -- public -----------------------------------------------------------------
    def run(self) -> dict[str, dict]:
        for index, day in enumerate(self.dates):
            folder = self.out / f"batch_date={day.isoformat()}"
            folder.mkdir(parents=True, exist_ok=True)
            planted: Counter = Counter()
            control = {
                "CUSTOMER": self._customers(folder, index, day, planted),
                "PRODUCT": self._products(folder),
                "FX_RATE": self._fx(folder, index, day),
                "ACCTMAST": self._accounts(folder, index, day, planted),
                "TRANFILE": self._transactions(folder, index, day, planted),
            }
            (folder / "CONTROL.json").write_text(json.dumps(control, indent=2))
            self.manifest[day.isoformat()] = {
                "planted": dict(planted),
                "rows": {name: item["records"] for name, item in control.items()},
            }
        self.out.joinpath("expected_defects.json").write_text(json.dumps(self.manifest, indent=2))
        return self.manifest

    # -- relational extracts ----------------------------------------------------
    def _csv(self, path: Path, header: list[str], rows: list[dict]) -> dict:
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, header, delimiter="|", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        return {"records": len(rows)}

    def _customers(self, folder: Path, index: int, day: date, planted: Counter) -> dict:
        header = ["customer_id", "full_name", "email", "country", "segment", "updated_at"]
        # Changes are stamped just after midnight, before any transaction of the day.
        stamp = datetime.combine(day, datetime.min.time()).isoformat(sep=" ")
        if index == 0:
            rows = [self._new_customer(i, stamp) for i in range(1, self.cfg.customers + 1)]
        else:
            changed = self.rng.sample(sorted(self.customers), self.cfg.customers // 50)
            rows = []
            for position, cid in enumerate(changed):
                row = dict(self.customers[cid], updated_at=stamp)
                if position % 4:  # one in four is resent with no real change
                    options = [s for s in SEGMENTS if s != row["segment"]]
                    row["segment"] = self.rng.choice(options)
                    planted["customer_changed"] += 1
                else:
                    planted["customer_unchanged"] += 1
                rows.append(row)
            start = len(self.customers) + 1
            rows += [self._new_customer(start + i, stamp) for i in range(10)]
        for row in rows:
            self.customers[row["customer_id"]] = dict(row)
        # Source formatting noise that Silver must standardise without creating a new version.
        output = [
            dict(r, country=r["country"].lower(), full_name=f" {r['full_name']} ") if i % 10 == 0 else dict(r)
            for i, r in enumerate(rows)
        ]
        for i in range(3):
            bad = self._new_customer(900000 + index * 10 + i, stamp)
            output.append(dict(bad, full_name=""))
            planted["customer_missing_name"] += 1
        if index == 0:
            for row in output[:5]:
                row["email"] = "not-an-email"
                self.customers[row["customer_id"]]["email"] = "not-an-email"
                planted["customer_bad_email_warning"] += 1
        if index == 2:  # the source adds a column on the last day
            header.append("preferred_channel")
            for row in output:
                row["preferred_channel"] = self.rng.choice(CHANNELS)
        return self._csv(folder / "CUSTOMER.csv", header, output)

    def _new_customer(self, number: int, stamp: str) -> dict:
        cid = f"C{number:09d}"
        return {
            "customer_id": cid,
            "full_name": f"{self.rng.choice(FIRST)} {self.rng.choice(LAST)}",
            "email": f"{cid.lower()}@example.com",
            "country": self.rng.choice(COUNTRIES),
            "segment": self.rng.choice(SEGMENTS),
            "updated_at": stamp,
        }

    def _products(self, folder: Path) -> dict:
        header = ["product_code", "product_name", "category"]
        return self._csv(
            folder / "PRODUCT.csv", header, [dict(zip(header, p, strict=True)) for p in PRODUCTS]
        )

    def _fx(self, folder: Path, index: int, day: date) -> dict:
        days = self._history(day) if index == 0 else [day]
        rows = [
            {"rate_date": d.isoformat(), "currency": ccy, "usd_rate": rate}
            for d in days
            for ccy, rate in FX.items()
        ]
        return self._csv(folder / "FX_RATE.csv", ["rate_date", "currency", "usd_rate"], rows)

    def _history(self, day: date) -> list[date]:
        return [day - timedelta(days=n) for n in range(self.cfg.history_days, -1, -1)]

    # -- mainframe files --------------------------------------------------------
    def _accounts(self, folder: Path, index: int, day: date, planted: Counter) -> dict:
        layout = copybook.load("ACCTMAST")
        stamp = day.strftime("%Y%m%d")
        count = self.cfg.accounts if index == 0 else 20
        start = len(self.accounts) + 1
        numbers = [f"A{start + i:09d}" for i in range(count)]
        owners = sorted(self.customers)
        rows = [self._account(n, self.rng.choice(owners), stamp) for n in numbers]
        if index == 0:
            for i in range(5):
                rows.append(self._account(f"A9{i:08d}", "C999999999", stamp))
                planted["account_unknown_customer"] += 1
        if index == 2:  # arrives a day after its first transactions
            rows.append(self._account("A800000001", owners[0], stamp))
        self.accounts += numbers
        return self._fixed(folder / "ACCTMAST.dat", layout, rows, "ledger_bal")

    def _account(self, number: str, owner: str, stamp: str) -> dict:
        return {
            "acct_no": number,
            "cust_id": owner,
            "prod_cd": self.rng.choice(PRODUCTS)[0],
            "open_date": "20200115",
            "status_cd": "A",
            "ledger_bal": Decimal(self.rng.randint(-50_000, 9_000_000)).scaleb(-2),
            "branch_cd": self.rng.choice(BRANCHES),
            "last_upd_date": stamp,
        }

    def _transactions(self, folder: Path, index: int, day: date, planted: Counter) -> dict:
        size = self.cfg.initial_transactions if index == 0 else self.cfg.daily_transactions
        days = self._history(day) if index == 0 else [day]
        rows = [self._transaction(self.rng.choice(days)) for _ in range(size)]

        defects = {
            "txn_zero_amount": {"txn_amt": Decimal("0")},
            "txn_corrupt_amount": {"txn_amt": CORRUPT_AMOUNT},
            "txn_unknown_account": {"acct_no": "A999999999"},
            "txn_future_date": {"txn_date": (day + timedelta(days=30)).strftime("%Y%m%d")},
            "txn_invalid_date": {"txn_date": "20261345"},
            "txn_bad_currency": {"currency_cd": "XXX"},
        }
        each = max(2, size // 1000)
        picks = iter(self.rng.sample(range(size), each * len(defects) + 3))
        broken = set()
        for name, change in defects.items():
            for _ in range(each):
                position = next(picks)
                rows[position].update(change)
                broken.add(position)
                planted[name] += 1
        if index == 1:
            for _ in range(3):
                position = next(picks)
                rows[position]["acct_no"] = "A800000001"
                broken.add(position)
                planted["txn_early_for_account"] += 1

        good = [r for i, r in enumerate(rows) if i not in broken]
        if self.previous_good:
            # Posted yesterday, delivered today.
            late = (day - timedelta(days=1)).strftime("%Y%m%d")
            for r in good[:each]:
                r["txn_date"] = late
            planted["txn_late_arriving"] = each
        repeats = [dict(r) for r in self.rng.sample(good, each * 2)]
        planted["txn_duplicate_in_batch"] = len(repeats)
        if self.previous_good:
            resent = [dict(r) for r in self.rng.sample(self.previous_good, each)]
            planted["txn_duplicate_across_batches"] = len(resent)
            repeats += resent
        self.previous_good = good
        return self._fixed(folder / "TRANFILE.dat", copybook.load("TRANFILE"), rows + repeats, "txn_amt")

    def _transaction(self, day: date) -> dict:
        number, self.next_txn = self.next_txn, self.next_txn + 1
        hour, minute, second = self.rng.randint(1, 23), self.rng.randint(0, 59), self.rng.randint(0, 59)
        return {
            "txn_id": f"T{number:011d}",
            "acct_no": self.rng.choice(self.accounts),
            "txn_date": day.strftime("%Y%m%d"),
            "txn_time": f"{hour:02d}{minute:02d}{second:02d}",
            "dr_cr_ind": self.rng.choice("DDC"),
            "txn_code": self.rng.choice(TXN_CODES),
            "txn_amt": Decimal(self.rng.randint(100, 500_000)).scaleb(-2),
            "currency_cd": self.rng.choice(tuple(FX)),
            "branch_cd": self.rng.choice(BRANCHES),
            "channel_cd": self.rng.choice(CHANNELS),
        }

    def _fixed(self, path: Path, layout: copybook.Layout, rows: list[dict], amount: str) -> dict:
        path.write_bytes(b"".join(codec.encode_record(layout, r) for r in rows))
        # The control total covers amounts that can be read; corrupt ones are counted as records only.
        total = sum((r[amount] for r in rows if isinstance(r[amount], Decimal)), Decimal("0.00"))
        return {"records": len(rows), "amount_total": str(total)}
