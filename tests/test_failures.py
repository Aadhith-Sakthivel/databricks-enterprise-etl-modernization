"""Shows that the controls catch real problems, not only that good data passes."""

from decimal import Decimal

import pytest

from etlmod import reconciliation, runner
from etlmod.legacy.reference_job import run_all

DAY = "2026-11-02"


def _status(rows):
    return {r["check_name"]: r["status"] for r in rows}


def test_tampering_with_gold_is_detected(spark, fresh):
    runner.run_pipeline(spark, fresh, (DAY,))
    fact = fresh.table("gold", "fact_transaction")
    victim = spark.table(fact).orderBy("txn_id").first()
    spark.sql(f"UPDATE {fact} SET net_amount_usd = net_amount_usd + 0.01 WHERE txn_id = '{victim.txn_id}'")
    status = _status(reconciliation.reconcile(spark, fresh, DAY, "tamper", fail_on_error=False))
    assert status["fact_amount_equals_silver"] == "FAIL"
    assert status["legacy_net_amount_usd"] == "FAIL"
    assert status["fact_count_equals_silver"] == "PASS"
    with pytest.raises(reconciliation.ReconciliationError, match="fact_amount_equals_silver"):
        reconciliation.reconcile(spark, fresh, DAY, "tamper")


def test_changing_the_rounding_rule_shows_up_in_the_parallel_run(spark, fresh):
    cfg = fresh.with_overrides(fx_rounding="half_up")
    with pytest.raises(reconciliation.ReconciliationError, match="legacy_net_amount_usd"):
        runner.run_pipeline(spark, cfg, (DAY,))
    rows = reconciliation.legacy_differences(spark, cfg, DAY).collect()
    assert rows
    # Same transactions, and never more than one cent apart on each.
    assert all(r.legacy_count == r.new_count for r in rows)
    assert all(abs(r.legacy_usd - r.new_usd) <= r.new_count * Decimal("0.01") for r in rows)


def test_truncated_file_stops_the_batch_and_is_audited(spark, fresh):
    path = f"{fresh.batch_path(DAY)}/TRANFILE.dat"
    with open(path, "rb") as handle:
        content = handle.read()
    with open(path, "wb") as handle:
        handle.write(content[:-7])
    with pytest.raises(ValueError, match="whole number of records"):
        runner.run_pipeline(spark, fresh, (DAY,))
    audit = spark.table(fresh.table("ops", "batch_audit")).collect()
    assert [(r.step, r.status) for r in audit] == [("bronze", "FAILED")]
    assert spark.table(fresh.table("gold", "fact_transaction")).count() == 0


def test_missing_records_fail_the_control_count(spark, fresh):
    path = f"{fresh.batch_path(DAY)}/TRANFILE.dat"
    with open(path, "rb") as handle:
        content = handle.read()
    with open(path, "wb") as handle:
        handle.write(content[:-800])  # ten whole records lost in transfer
    run_all(fresh.landing_path, (DAY,))
    with pytest.raises(reconciliation.ReconciliationError, match="control_count:TRANFILE"):
        runner.run_pipeline(spark, fresh, (DAY,))


def test_missing_control_totals_are_not_treated_as_a_pass(spark, fresh):
    with open(f"{fresh.batch_path(DAY)}/CONTROL.json", "w") as handle:
        handle.write("{}")
    with pytest.raises(reconciliation.ReconciliationError, match="no control totals"):
        runner.run_pipeline(spark, fresh, (DAY,))
