"""End-to-end results after three daily batches, compared with the defects that were planted."""

from collections import Counter

from pyspark.sql import functions as F

from etlmod import runner


def _planted(manifest, key):
    return sum(day["planted"].get(key, 0) for day in manifest.values())


def _snapshot(spark, cfg):
    """Order-independent fingerprint of every business table."""
    tables = [
        ("silver", t)
        for t in ("customer_history", "product", "fx_rate", "account", "transaction", "quarantine")
    ]
    tables += [("gold", t) for t in ("fact_transaction", "kpi_branch_daily", "kpi_segment_country")]
    result = {}
    for layer, name in tables:
        df = spark.table(cfg.table(layer, name))
        digest = F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)"))
        result[name] = tuple(df.agg(F.count("*"), digest).first())
    return result


def test_every_reconciliation_check_passes(spark, loaded):
    rows = spark.table(loaded.table("ops", "reconciliation")).collect()
    assert len(rows) == 3 * 19
    assert [r for r in rows if r.status != "PASS"] == []


def test_quarantine_holds_exactly_the_planted_defects(spark, loaded, manifest):
    rows = spark.table(loaded.table("silver", "quarantine")).collect()
    open_rules = Counter((r.source_name, *r.failed_rules) for r in rows if r.status == "OPEN")
    assert open_rules == {
        ("CUSTOMER", "NAME_PRESENT"): _planted(manifest, "customer_missing_name"),
        ("ACCTMAST", "CUSTOMER_KNOWN"): _planted(manifest, "account_unknown_customer"),
        ("TRANFILE", "AMOUNT_POSITIVE"): _planted(manifest, "txn_zero_amount"),
        ("TRANFILE", "AMOUNT_READABLE"): _planted(manifest, "txn_corrupt_amount"),
        ("TRANFILE", "ACCOUNT_KNOWN"): _planted(manifest, "txn_unknown_account"),
        ("TRANFILE", "DATE_NOT_IN_FUTURE"): _planted(manifest, "txn_future_date"),
        ("TRANFILE", "DATE_VALID"): _planted(manifest, "txn_invalid_date"),
        ("TRANFILE", "FX_RATE_AVAILABLE"): _planted(manifest, "txn_bad_currency"),
    }
    duplicates = sum(r.status == "DUPLICATE" for r in rows)
    assert duplicates == _planted(manifest, "txn_duplicate_in_batch") + _planted(
        manifest, "txn_duplicate_across_batches"
    )


def test_transactions_waiting_for_an_account_are_released(spark, loaded, manifest):
    rows = spark.table(loaded.table("silver", "quarantine")).where("status = 'RESOLVED'").collect()
    assert len(rows) == _planted(manifest, "txn_early_for_account") == 3
    assert {(r.batch_id, r.resolved_batch_id) for r in rows} == {("2026-11-03", "2026-11-04")}
    fact = spark.table(loaded.table("gold", "fact_transaction"))
    assert fact.where("account_no = 'A800000001'").count() == 3


def test_customer_history(spark, loaded, manifest):
    history = spark.table(loaded.table("silver", "customer_history"))
    first_day = manifest["2026-11-02"]
    initial = first_day["rows"]["CUSTOMER"] - first_day["planted"]["customer_missing_name"]
    # Two later days add 10 new customers each. Resent but unchanged customers add no version.
    assert history.count() == initial + 20 + _planted(manifest, "customer_changed")
    assert history.where("is_current").count() == initial + 20
    assert history.select("customer_sk").distinct().count() == history.count()


def test_fact_uses_the_customer_version_in_force(spark, loaded):
    fact = spark.table(loaded.table("gold", "fact_transaction"))
    versions = spark.table(loaded.table("silver", "customer_history"))
    joined = fact.join(versions, "customer_sk")
    assert joined.count() == fact.count()
    assert joined.where("txn_ts < effective_from OR txn_ts >= effective_to").count() == 0
    assert joined.where("NOT is_current").count() > 0  # older facts keep the old version


def test_added_source_column_reaches_silver(spark, loaded):
    bronze = spark.table(loaded.table("bronze", "customer"))
    assert bronze.where("preferred_channel IS NOT NULL").select("batch_id").distinct().count() == 1
    history = spark.table(loaded.table("silver", "customer_history"))
    assert history.where("preferred_channel IS NOT NULL").count() > 0


def test_email_is_masked_in_gold(spark, loaded):
    emails = spark.table(loaded.table("gold", "dim_customer")).where("email_masked LIKE '%@%'")
    assert emails.where("email_masked NOT RLIKE '^.[*]{3}@'").count() == 0


def test_rerunning_every_batch_changes_nothing(spark, loaded):
    before = _snapshot(spark, loaded)
    runner.run_pipeline(spark, loaded)
    assert _snapshot(spark, loaded) == before
