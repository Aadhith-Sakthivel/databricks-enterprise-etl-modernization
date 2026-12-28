# Screenshot guide

Run notebooks `00` to `05` in order, then capture these. The images already in `screenshots/` come from the run on 28 December 2026. Save new ones in `screenshots/` with the names shown. Hide the browser address bar and your email first.

| File | Where | What it shows |
|---|---|---|
| `01_pipeline_run.png` | Notebook 02, last table | Every step of all three batches succeeded, with timings |
| `02_ebcdic_decode.png` | Notebook 01, last cell | Raw mainframe bytes next to the decoded record |
| `03_layers.png` | Notebook 03, first table | Row counts across Bronze, Silver, Gold and quarantine |
| `04_customer_history.png` | Notebook 03, customer history | One customer with two versions and their dates |
| `05_reconciliation.png` | Notebook 04, first table | Expected and actual values for each check |
| `06_quarantine.png` | Notebook 04, second table | Rejected records grouped by reason |
| `07_rerun.png` | Notebook 05, first output | Row counts and totals unchanged after a second run |
| `08_lineage.png` | Catalog, `etlmod_gold.fact_transaction`, Lineage | Tables that feed the fact table, and tables built from it. Use the list, because the graph shows your email |
