"""Stand-in for the legacy DataStage jobs, written in plain Python.

It reads the same source files and writes the legacy warehouse output used by the parallel
run. It shares only the copybook layouts and file codec with the generator and imports
nothing from the Spark pipeline, so agreement between the two is a real check.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from datetime import date, datetime
from decimal import ROUND_DOWN, Decimal
from pathlib import Path

from etlmod.legacy import codec, copybook

CENT = Decimal("0.01")
VALID_COUNTRIES = {"SG", "AE", "DE", "NL", "IE"}


def _date(text: str) -> date | None:
    try:
        return datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        return None


def _read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle, delimiter="|"))


class LegacyWarehouse:
    def __init__(self, landing: str | Path):
        self.landing = Path(landing)
        self.versions: dict[str, list[tuple]] = defaultdict(list)
        self.accounts: set[str] = set()
        self.fx: dict[tuple[date, str], Decimal] = {}
        self.facts: dict[str, tuple] = {}
        self.reject_link: list[dict] = []

    def run_batch(self, batch_id: str) -> None:
        folder = self.landing / f"batch_date={batch_id}"
        self._customer_job(folder)
        self._account_job(folder)
        self._transaction_job(folder, date.fromisoformat(batch_id))
        self._write(folder / "legacy_dw")

    def _customer_job(self, folder: Path) -> None:
        for row in _read_csv(folder / "CUSTOMER.csv"):
            name, country = row["full_name"].strip(), row["country"].strip().upper()
            if not name or country not in VALID_COUNTRIES:
                continue
            tracked = (name, row["email"].strip().lower(), country, row["segment"].strip().upper())
            history = self.versions[row["customer_id"]]
            if not history or history[-1] != tracked:
                history.append(tracked)

    def _account_job(self, folder: Path) -> None:
        content = (folder / "ACCTMAST.dat").read_bytes()
        for row in codec.decode_file(copybook.load("ACCTMAST"), content):
            if row["cust_id"] in self.versions and row["ledger_bal"] is not None:
                self.accounts.add(row["acct_no"])

    def _transaction_job(self, folder: Path, business_date: date) -> None:
        for row in _read_csv(folder / "FX_RATE.csv"):
            key = (date.fromisoformat(row["rate_date"]), row["currency"])
            self.fx[key] = Decimal(row["usd_rate"])
        content = (folder / "TRANFILE.dat").read_bytes()
        incoming = codec.decode_file(copybook.load("TRANFILE"), content)
        # Records rejected for an unknown account are fed back in on the next run.
        pending, self.reject_link = self.reject_link + incoming, []
        for row in pending:
            day, amount = _date(row["txn_date"]), row["txn_amt"]
            rate = self.fx.get((day, row["currency_cd"]))
            if day is None or day > business_date or not amount or amount < 0 or rate is None:
                continue
            if row["acct_no"] not in self.accounts:
                self.reject_link.append(row)
                continue
            sign = 1 if row["dr_cr_ind"] == "C" else -1
            usd = (amount * rate).quantize(CENT, rounding=ROUND_DOWN) * sign
            self.facts.setdefault(row["txn_id"], (day, row["branch_cd"], usd))

    def _write(self, folder: Path) -> None:
        folder.mkdir(exist_ok=True)
        totals: dict[tuple, list] = defaultdict(lambda: [0, Decimal("0.00")])
        for day, branch, usd in self.facts.values():
            totals[day, branch][0] += 1
            totals[day, branch][1] += usd
        with (folder / "FACT_DAILY.csv").open("w", newline="") as handle:
            writer = csv.writer(handle, delimiter="|", lineterminator="\n")
            writer.writerow(["txn_date", "branch_code", "txn_count", "net_amount_usd"])
            for (day, branch), (count, usd) in sorted(totals.items()):
                writer.writerow([day.isoformat(), branch, count, usd])
        with (folder / "DIM_CUSTOMER_VERSIONS.csv").open("w", newline="") as handle:
            writer = csv.writer(handle, delimiter="|", lineterminator="\n")
            writer.writerow(["customer_id", "version_count", "current_segment"])
            for cid, history in sorted(self.versions.items()):
                writer.writerow([cid, len(history), history[-1][3]])


def run_all(landing: str | Path, batch_ids: tuple[str, ...]) -> LegacyWarehouse:
    warehouse = LegacyWarehouse(landing)
    for batch_id in batch_ids:
        warehouse.run_batch(batch_id)
    return warehouse
