"""Declarative data-quality rules."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REJECT, WARN = "REJECT", "WARN"


@dataclass(frozen=True)
class Rule:
    name: str
    valid_when: str  # SQL condition; NULL counts as a failure
    severity: str = REJECT


CUSTOMER_RULES = (
    Rule("CUSTOMER_ID_FORMAT", "customer_id RLIKE '^C[0-9]{9}$'"),
    Rule("NAME_PRESENT", "length(full_name) > 0"),
    Rule("COUNTRY_KNOWN", "country IN ('SG','AE','DE','NL','IE')"),
    Rule("UPDATED_AT_VALID", "source_updated_at IS NOT NULL"),
    Rule("EMAIL_FORMAT", "email RLIKE '^[^@ ]+@[^@ ]+[.][^@ ]+$'", WARN),
)
ACCOUNT_RULES = (
    Rule("ACCOUNT_NO_FORMAT", "account_no RLIKE '^A[0-9]{9}$'"),
    Rule("CUSTOMER_KNOWN", "customer_known"),
    Rule("BALANCE_READABLE", "ledger_balance IS NOT NULL"),
)
TRANSACTION_RULES = (
    Rule("TXN_ID_FORMAT", "txn_id RLIKE '^T[0-9]{11}$'"),
    Rule("DATE_VALID", "txn_ts IS NOT NULL"),
    Rule("DATE_NOT_IN_FUTURE", "txn_date IS NULL OR txn_date <= to_date(batch_id)"),
    Rule("AMOUNT_READABLE", "amount IS NOT NULL"),
    Rule("AMOUNT_POSITIVE", "amount IS NULL OR amount > 0"),
    Rule("DIRECTION_KNOWN", "dr_cr_ind IN ('D','C')"),
    Rule("ACCOUNT_KNOWN", "account_known"),
    # Skipped when the date is already invalid or in the future, so one fault gives one reason.
    Rule(
        "FX_RATE_AVAILABLE",
        "txn_date IS NULL OR txn_date > to_date(batch_id) OR usd_rate IS NOT NULL",
    ),
)


def apply_rules(df: DataFrame, rules: tuple[Rule, ...]) -> DataFrame:
    """Adds failed_rules (rejecting) and dq_warnings (informational) arrays."""

    def failures(severity: str):
        flags = [
            F.when(~F.coalesce(F.expr(f"({r.valid_when})"), F.lit(False)), F.lit(r.name))
            for r in rules
            if r.severity == severity
        ]
        if not flags:
            return F.array().cast("array<string>")
        return F.filter(F.array(*flags), lambda name: name.isNotNull())

    return df.withColumns({"failed_rules": failures(REJECT), "dq_warnings": failures(WARN)})
