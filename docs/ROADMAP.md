# dataframe Roadmap

Tracks the planned evolution of `lin-community/dataframe` (currently `v0.3.2`, `Lin >= 0.22.0`).

## Stage 1 — Current Baseline (`v0.3.x`, Completed)

- Pure-Lin `[pure]` columnar `Series`, `DataFrame`, CSV, NDJSON, and Parquet Pro (`Uncompressed`, `Snappy`, `Gzip`, `Zstd`, `Lz4Raw`, `RLE_DICTIONARY`, `DATA_PAGE_V2`, RowGroup `Statistics` & `ParquetPredicate` pushdown).
- Single-pass typed hash aggregation (`GroupBy.Agg`), linked hash joins (`InnerJoinOn`/`LeftJoinOn`), ping-pong merge sort (`SortBy`), SIMD `F64x2` `Series.Std`, SIMD `U8x16` CSV scanning, and zero-alloc `*Into` output APIs.

## Stage 2 — Arrow Interop & Extended Analytics (`v0.4.x`)

- **Zero-Copy `arrow` Bridge**: Optional/companion conversion between `dataframe.DataFrame` / `Series` and `lin-community/arrow` `RecordBatch` / `ArrowArray` (prerequisite: stable `arrow >=0.2.3` IPC and validity bitmap layout).
- **Extended Column Types**: Date32 / Timestamp / Decimal128 column types and Parquet logical type annotations (`DATE`, `TIMESTAMP`, `DECIMAL`).
- **Parquet Page Index & Bloom Filters**: Optional `ColumnIndex` / `OffsetIndex` page-level pruning inside surviving RowGroups.

## Stage 3 — S-Tier Hardening & Long-Run Verification (`v0.5.x`)

- **Dedicated Multi-Worker Stress & Fuzzing Harness**: Sustained `>=60s` concurrent stress test covering Parquet encode/decode, CSV fuzzing, join/groupby memory bounds, and adversarial Thrift inputs under `--opt speed` and `--race`.
- **Nested Column Evaluation**: Assess Dremel definition/repetition-level decoding for `LIST` / `STRUCT` Parquet files if required by downstream `lindb` or analytics consumers.

## Quality Tier Exit Criteria (Honest Status)

| Tier | Criteria | Current Status |
| :--- | :--- | :--- |
| **B / A** | `lin fmt --check`, `lin check --deny-warnings`, `lin test --no-cache` (def/opt/`--race`), zero FFI, `<=600L` non-test modules, adversarial Parquet tests, documented `Lin 0.22.0` benchmarks | **Met (`0.3.2`)** |
| **S** | Permanent fault-injection regression suite + `>=60s` multi-worker `--opt speed` stress report with RSS/leak bounds + cross-platform Linux soak | **Planned (Stage 3)** |
