# Enterprise ETL modernization on Databricks

A simulated migration of a bank's DataStage and mainframe batch ETL to Databricks and Delta Lake. It decodes EBCDIC files, builds a star schema with customer history, and checks the result against the output of the old system to the cent.

> This is a portfolio project. The company, data and legacy system are synthetic. No client code or data was used.

## The problem

A fictional bank runs nightly DataStage jobs that read database extracts and mainframe files. The jobs are hard to change, and nobody can easily show that their output is complete. The bank wants to move to Databricks without its reports changing.

The goals are to:

- load daily files incrementally, and allow any batch to be rerun safely
- keep every source record, including rejected ones, with a reason
- keep customer history, so old transactions show the customer as they were at the time
- prove that the new platform matches the old one before switching over

## Architecture

```mermaid
flowchart LR
  subgraph legacy["Simulated legacy estate"]
    db["Relational extracts<br/>CUSTOMER, PRODUCT, FX_RATE<br/>pipe-delimited CSV"]
    mf["Mainframe files<br/>ACCTMAST, TRANFILE<br/>EBCDIC, COMP-3"]
    ctl["CONTROL.json<br/>record counts and amounts"]
    ds["Legacy job stand-in<br/>plain Python"]
  end
  subgraph lakehouse["Databricks, Unity Catalog, Delta Lake"]
    bronze["Bronze<br/>records as received"]
    silver["Silver<br/>typed, validated, deduplicated<br/>SCD Type 2 customers"]
    quarantine["Quarantine<br/>rejects and duplicates"]
    gold["Gold<br/>star schema and summaries"]
    recon["Reconciliation<br/>19 checks per batch"]
  end
  db --> bronze
  mf --> bronze
  bronze --> silver --> gold
  silver --> quarantine
  quarantine -. "released when the account arrives" .-> silver
  db --> ds
  mf --> ds
  ds -- "legacy totals" --> recon
  ctl --> recon
  bronze --> recon
  silver --> recon
  gold --> recon
```

| Layer | What happens |
|---|---|
| Bronze | Stores records as received. Mainframe records stay as raw bytes. |
| Silver | Decodes, standardises, validates and removes duplicates. Bad records go to quarantine. |
| Gold | `fact_transaction`, customer, account and date dimensions, and two summaries. |
| Ops | Audit log for each step and 19 reconciliation checks per batch. |

**Stack:** PySpark, Spark SQL, Delta Lake, Unity Catalog, Python, pytest, GitHub Actions.

## What the source data contains

Three business days are generated from a fixed seed: 140,320 transaction records, 8,046 account records and 5,229 customer rows. They include planted faults that real feeds have:

- corrupt packed decimals, zero amounts, and impossible or future dates
- unknown accounts, customers and currencies
- duplicates within a file and across days
- transactions that arrive a day late, or before their account exists
- customers resent with no real change, or with different spacing and letter case
- a new column added by the source on day three

## Results

Run on Databricks Free Edition (serverless compute) on 28 December 2026. All 57 reconciliation checks passed, 19 for each of the three batches.

| Batch | Transactions in Gold, running total | Net amount in USD, legacy job | Net amount in USD, Databricks | Difference |
|---|---:|---:|---:|---:|
| 2026-11-02 | 99,400 | -63,854,904.37 | -63,854,904.37 | 0.00 |
| 2026-11-03 | 119,277 | -76,014,739.70 | -76,014,739.70 | 0.00 |
| 2026-11-04 | 139,160 | -89,056,338.02 | -89,056,338.02 | 0.00 |

- **Every record is accounted for.** Of 140,320 transaction records received, 139,160 reached Gold, 840 were rejected with a reason, and 320 were recorded as duplicates.
- **Late accounts are handled.** Three transactions were held until their account arrived, then released.
- **Reruns are safe.** Running all three batches again left the row counts, customer versions, quarantine and net amount unchanged.
- **Run time.** The 12 steps took about 196 seconds in total. This is one run on a small data set, not a benchmark.

The automated tests use a smaller generated data set and run on GitHub Actions for each push.

### Screenshots from Databricks

**Pipeline run.** Every step of the three batches succeeded, with timings in seconds.

![Pipeline run](screenshots/01_pipeline_run.png)

**Mainframe decoding.** The first transaction record as raw EBCDIC bytes, then decoded through the copybook.

![Mainframe decoding](screenshots/02_ebcdic_decode.png)

**Rows in each layer.** Bronze keeps everything received. Silver and Gold hold the accepted transactions.

![Rows in each layer](screenshots/03_layers.png)

**Customer history.** A customer whose segment changed, with both versions kept.

![Customer history](screenshots/04_customer_history.png)

**Reconciliation.** Checks for the third batch. Expected and actual values match.

![Reconciliation](screenshots/05_reconciliation.png)

**Quarantine.** Rejected and duplicate records, grouped by reason.

![Quarantine](screenshots/06_quarantine.png)

**Rerun.** Totals are unchanged after loading all three batches again.

![Rerun](screenshots/07_rerun.png)

**Lineage in Unity Catalog.** The fact table reads from Silver tables and feeds both summary tables.

![Lineage in Unity Catalog](screenshots/08_lineage.png)

## Run it on Databricks Free Edition

1. In Databricks, create a Git folder from this repository.
2. Open `notebooks/` and run `00_setup` to `05_rerun_and_history` in order on serverless compute.
3. Use [the screenshot guide](docs/screenshot_guide.md) to capture results.

Settings are in [`conf/pipeline.yml`](conf/pipeline.yml). If your catalog is not called `workspace`, change `catalog` and `landing_path` there.

## Run the tests locally

You need Python 3.11 or later and Java 17 or 21.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check .
pytest -q                               # everything
pytest -q tests/test_legacy_files.py    # seconds, no Spark
```

The first run downloads the Delta Lake JARs from Maven Central.

| Suite | Covers |
|---|---|
| `test_legacy_files` | Copybooks, packed decimals, repeatable generation, configuration |
| `test_transformations` | Spark decoding against plain Python, rules, rounding, schema drift |
| `test_pipeline` | Planted faults against quarantine, customer history, rerun safety |
| `test_failures` | Tampered data, truncated files, lost records and missing control totals are caught |

## Performance and cost

- Decoding uses built-in Spark functions, not Python UDFs.
- Batches are incremental. The two summary tables are rebuilt each time because they are small.
- The fact table uses liquid clustering on date and branch. At this size it makes no measurable difference, and none is claimed.
- Everything runs within Databricks Free Edition. No paid cloud service is needed.

## What this project proves

- EBCDIC and COMP-3 files can be decoded in Spark without UDFs and checked field by field.
- The pipeline can be rerun without changing its results.
- The reconciliation catches missing, altered and duplicated data, as well as good runs.

## What this project does not prove

- Performance at enterprise scale. The data fits easily on one machine.
- Experience with a specific client or a real DataStage export. The legacy job is a Python stand-in.
- Production operations such as scheduling, alerting, access reviews or disaster recovery.

## More detail

- [Design decisions and known limitations](docs/design_decisions.md)
- [DataStage mapping](docs/legacy_mapping.md)
- [Data dictionary](docs/data_dictionary.md)
- [Sample queries](sql/sample_queries.sql)
- [Interview questions with answers](docs/interview_questions.md)
