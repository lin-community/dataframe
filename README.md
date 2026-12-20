# dataframe

Pure-Lin (`[pure]`) columnar `Series`, `DataFrame`, CSV/NDJSON codecs, and Apache Parquet reader/writer with zero external dependencies and zero FFI.

## Features

- **Typed Nullable `Series`** (`src/series.lin`):
  - Column types: `Int64`, `Float64`, `Bool`, `Utf8`, `Binary` with explicit validity bitmaps (`List[Bool]`).
  - Summary aggregations: `Sum`, `Mean`, `Std`, `Min`, `Max`, `NullCount`, `ValidCount`, `Slice`, `Take`.
- **Columnar `DataFrame`** (`src/dataframe.lin`):
  - Schema & row operations: `Select`, `Drop`, `Rename`, `WithColumn`, `Head`, `Tail`, `Slice`, `Filter` (predicate closure), `FilterByMask`, `SortBy` (stable merge sort, nulls always last).
  - Grouping & joins: `GroupBy` + `Agg` (`Count`, `Sum`, `Mean`, `Min`, `Max`), `InnerJoin` / `InnerJoinOn`, `LeftJoin` / `LeftJoinOn`.
  - Diagnostics: `Describe()` summary table and aligned ASCII box formatter `ToTableString()`.
  - Built-in **CSV** (`FromCsv` / `ToCsv` with RFC 4180 quoting and automatic type inference) and **NDJSON** (`FromJsonLines` / `ToJsonLines`).
- **Pure-Lin Apache Parquet Reader & Writer** (`src/thrift.lin`, `src/parquet.lin`):
  - Full **Apache Thrift Compact Protocol** (`TCompactProtocol`) encoder & decoder (ZigZag varints, field delta encoding, nested structs, lists, maps, doubles, booleans, binary, forward-compatible unknown field skipping).
  - Standard `PAR1` header/footer, `FileMetaData`, `SchemaElement`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, `PageHeader` (`DATA_PAGE`).
  - **RLE/Bit-Packing Hybrid** codec for nullable definition levels.
  - **PLAIN** encoding for `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, and `BYTE_ARRAY` (`UTF8` / `Binary`).
  - **UNCOMPRESSED** and pure-Lin **Snappy** raw block compression (`SnappyCompress` / `SnappyDecompress`), plus multi-row-group support.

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
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
