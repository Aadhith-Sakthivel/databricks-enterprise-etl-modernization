# Design decisions

**1. Bronze stores mainframe records as raw bytes.** If a decoding rule turns out to be wrong, Silver can be rebuilt without asking the source team to resend files.

**2. EBCDIC and COMP-3 are decoded with built-in Spark functions.** Spark has no EBCDIC charset, so bytes are read as Latin-1 and mapped with `translate`. Packed decimals are read from their hex form. This avoids Python UDFs, which add serialisation cost and run in a memory-limited sandbox on serverless. A test compares every decoded field with a separate plain-Python decoder.

**3. The copybook is the only layout definition.** The generator, the legacy job and the Spark decoder all parse the same `.cpy` files. The trade-off is that a mistake in the copybook parser would affect all three, so record lengths and known byte patterns are tested directly.

**4. The legacy job is written separately from the pipeline.** It is plain Python and imports nothing from the Spark modules. Agreement would mean little if both sides shared the transformation code.

**5. Every load can be repeated.** Bronze replaces one batch at a time with `replaceWhere`. Silver and Gold use `MERGE` on business keys. A test reruns all batches and compares a fingerprint of every table.

**6. Surrogate keys are hashes.** `xxhash64(customer_id, effective_from)` gives the same key after a full rebuild, which an identity column does not. A 64-bit hash can collide in theory, so uniqueness is tested. At billions of versions, a wider hash would be safer.

**7. Duplicates are recorded, not dropped.** This allows an exact check: Bronze records equal Silver transactions plus held records.

**8. A new source column needs approval.** Columns listed under `allowed_new_columns` load without a code change. Any other added or missing column stops the batch.

**9. Checks that cannot run count as failures.** During development the control file was parsed as empty and the control checks were silently skipped. Missing control totals now raise an error.

## Known limitations

- A customer change that arrives late, with a date older than the current version, is ignored. Inserting it into the middle of the history would also mean re-pointing existing facts.
- When a customer changes several times within one extract, only the last change is kept.
- Accounts keep only their latest version. Accounts rejected for an unknown customer are not retried automatically.
- `MERGE` statements commit one table at a time. If a run stops halfway, tables can be out of step until the batch is rerun.
- Quarantine keeps account numbers and amounts. Real data would need restricted access there.
- Rows in the relational extracts are numbered with a window that has no partition, so Spark handles each extract on one task and prints a warning. That is fine for a few thousand rows, but a large extract would need another way to number them.
