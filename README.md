# dataframe

Pure-Lin (`[pure]`) columnar `Series`, `DataFrame`, CSV/NDJSON codecs, and Apache Parquet reader/writer with zero external dependencies and zero FFI.

## Features

- **Typed Nullable `Series`** (`src/series.lin`):
  - Column types: `Int64`, `Float64`, `Bool`, `Utf8`, `Binary` with explicit validity bitmaps (`List[Bool]`).
  - Summary aggregations: `Sum`, `Mean`, `Std`, `Min`, `Max`, `NullCount`, `ValidCount`, `Slice`, `Take` (single-pass typed loops without per-cell `Option`/`Scalar` boxing).
- **Columnar `DataFrame`** (`src/dataframe.lin`):
  - Schema & row operations: `Select`, `Drop`, `Rename`, `WithColumn`, `Head`, `Tail`, `Slice`, `Filter` (predicate closure), `FilterByMask`, `SortBy` (single-buffer stable merge sort, nulls always last).
  - O(1) column lookup via a cached `name -> index` map (`HasColumn`, `Column`).
  - Grouping & joins: `GroupBy` + `Agg` (`Count`, `Sum`, `Mean`, `Min`, `Max`), `InnerJoin` / `InnerJoinOn`, `LeftJoin` / `LeftJoinOn`.
  - Diagnostics: two-pass unboxed `Describe()` summary table and aligned ASCII box formatter `ToTableString()`.
  - Built-in **CSV** (`FromCsv` / `ToCsv` with RFC 4180 quoting and automatic type inference) and **NDJSON** (`FromJsonLines` / `ToJsonLines`).
- **Pure-Lin Apache Parquet Reader & Writer** (`src/thrift.lin`, `src/parquet.lin`, `src/wire.lin`):
  - Full **Apache Thrift Compact Protocol** (`TCompactProtocol`) encoder & decoder (ZigZag varints, field delta encoding, nested structs, lists, maps, doubles, booleans, binary, forward-compatible unknown field skipping with a 64-level depth guard).
  - Standard `PAR1` header/footer, `FileMetaData`, `SchemaElement`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, `PageHeader` (`DATA_PAGE`), decoded via field-ID match dispatch and zero-copy footer/page views.
  - **RLE/Bit-Packing Hybrid** codec for nullable definition levels (decoded directly into the validity bitmap).
  - **PLAIN** encoding for `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, and `BYTE_ARRAY` (`UTF8` / `Binary`), decoded directly into typed column builders (no intermediate `Scalar` boxing).
  - **UNCOMPRESSED** and pure-Lin **Snappy** raw block compression (`SnappyCompress` / `SnappyDecompress`), plus multi-row-group support.
  - `FromParquetWith` / `ParquetReadOptions` for column projection and per-row-group decompressed memory limits (`maxRowGroupBytes`, default 256 MiB).

## Quick Start

```lin
import dataframe

let df = try dataframe.DataFrame.FromCsv("dept,amount\neng,100.0\nsales,50.0\neng,200.0\n")
let gb = try df.GroupBy(["dept"])
let summary = try gb.Agg([
	dataframe.AggSpec.Count("amount", "n"),
	dataframe.AggSpec.Sum("amount", "total"),
	dataframe.AggSpec.Mean("amount", "avg")
])
Println(summary.ToTableString())

// Round-trip via standard Snappy-compressed Apache Parquet
let parquetBytes = try summary.ToParquet()
let loaded = try dataframe.DataFrame.FromParquet(parquetBytes)

// Project only selected columns and cap per-row-group decompressed bytes
let idOnly = try dataframe.DataFrame.FromParquetWith(
	parquetBytes,
	dataframe.ParquetReadOptions.Project(["dept", "n"]),
)
```

## Benchmarks

```bash
lin bench . --samples 5 --format table
```

Benchmark cases cover 100k-row `Series.Sum`, `DataFrame.Slice`, `DataFrame.FilterByMask`, 10k-row `GroupBy.Agg`, `SortBy`, `ToCsv`, and Snappy/column-projected Parquet decoding (`src/dataframe_bench_test.lin`).

## Development

```bash
lin fmt --check .
lin check --deny-warnings .
lin test --no-cache .
lin bench . --samples 5
```

## Known Limitations

- **Parquet encoding & compression**: the reader supports only PLAIN-encoded data pages with UNCOMPRESSED or SNAPPY compression; dictionary-encoded data pages (the default output of pyarrow/pandas) cannot be read.

## License

Apache-2.0 — see [LICENSE](LICENSE).
