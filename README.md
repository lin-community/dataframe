# dataframe

Pure-Lin (`[pure]`) columnar `Series`, `DataFrame`, CSV/NDJSON codecs, and Apache Parquet Pro reader/writer with zero FFI and pure-Lin compression dependencies (`gzip`, `zstd-pure`, `lz4`).

[中文文档](README.zh-CN.md)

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
- **Pure-Lin Apache Parquet Pro Reader & Writer** (`src/thrift.lin`, `src/parquet.lin`, `src/parquet_codec.lin`, `src/parquet_dict.lin`, `src/parquet_v2.lin`, `src/parquet_stats.lin`, `src/parquet_pushdown.lin`, `src/wire.lin`):
  - Full **Apache Thrift Compact Protocol** (`TCompactProtocol`) encoder & decoder (ZigZag varints, field delta encoding, nested structs, lists, maps, doubles, booleans, binary, forward-compatible unknown field skipping with a 64-level depth guard).
  - Standard `PAR1` header/footer, `FileMetaData`, `SchemaElement`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, `PageHeader` (`DATA_PAGE`, `DICTIONARY_PAGE`, `DATA_PAGE_V2`, `INDEX_PAGE`), decoded via field-ID match dispatch.
  - **Compression codecs**: `Uncompressed` (`0`), `Snappy` (`1`), `Gzip` (`2`, RFC 1952 via `lin-community/gzip`), `Zstd` (`6`, via `lin-community/zstd-pure`), `Lz4Raw` (`7`, raw block via `lin-community/lz4`), plus read-only compatibility for legacy Hadoop `Lz4` (`5`). Every decoder uses bounded decompression caps (`maxRowGroupBytes`) to reject decompression bombs before allocation.
  - **`RLE_DICTIONARY`** (and legacy `PLAIN_DICTIONARY` read compatibility): automatic low-cardinality dictionary encoding/decoding across `Utf8`, `Binary`, `Int64`, `Float64` (plus `INT32` / `FLOAT` on read), achieving 5x–20x smaller payloads on low-cardinality string columns.
  - **`DATA_PAGE_V2`** read support (uncompressed repetition/definition levels with optionally compressed `PLAIN` or `RLE_DICTIONARY` payloads).
  - **RowGroup `Statistics` & Predicate Pushdown**: writes canonical `min_value`, `max_value`, and `null_count` per column chunk; read-side `ParquetPredicate` (`Eq`, `NotEq`, `Lt`, `LtEq`, `Gt`, `GtEq`, `IsNull`, `IsNotNull`) skips irrelevant RowGroups before decompression, with pruning stats via `FromParquetWithStats` / `ReadParquetWithStats`.
  - **PLAIN** encoding for `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, and `BYTE_ARRAY` (`UTF8` / `Binary`), plus **RLE/Bit-Packing Hybrid** definition levels decoded directly into typed column builders.
  - `FromParquetWith` / `ParquetReadOptions` for column projection, predicate pushdown, and per-row-group decompressed memory limits (`maxRowGroupBytes`, default 256 MiB).

## Quick Start

```lin
import dataframe

let df = try dataframe.DataFrame.FromCsv("id,dept,amount\n1,eng,100.0\n2,sales,50.0\n3,eng,200.0\n")
let gb = try df.GroupBy(["dept"])
let summary = try gb.Agg([
	dataframe.AggSpec.Count("amount", "n"),
	dataframe.AggSpec.Sum("amount", "total"),
	dataframe.AggSpec.Mean("amount", "avg")
])
Println(summary.ToTableString())

// Write Parquet with Zstd compression, RLE_DICTIONARY, and RowGroup Statistics
let pqBytes = try df.ToParquetWith(dataframe.ParquetWriteOptions{
	compression: .Zstd
	rowGroupSize: 10000
	enableDictionary: true
	writeStatistics: true
})
let loaded = try dataframe.DataFrame.FromParquet(pqBytes)

// Column projection + RowGroup Predicate Pushdown with skip diagnostics
let opts = dataframe.ParquetReadOptions.ProjectWithPredicates(
	["dept", "amount"],
	[dataframe.ParquetPredicate.GtEq("id", .Int64(2))],
)
let res = try dataframe.DataFrame.FromParquetWithStats(pqBytes, opts)
Println(res.frame.ToTableString())
```

## Performance Baselines

Measured with isolated `Lin 0.20.2` (`aarch64-macos`) via `lin bench . --samples 5 --time 200ms`:

| Benchmark | Median | Mean | Throughput | B/op | allocs/op |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `BenchSeriesSum100k` | 1.3 ms | 1.2 ms | 590.7 MB/s | 0 B | 0 |
| `BenchDataFrameSlice10k` | 2.1 ms | 2.0 ms | 107.7 MB/s | 264.8 KB | 26 |
| `BenchDataFrameGroupByAgg10k` | 18.9 ms | 20.5 ms | 12.1 MB/s | 885.8 KB | 20,205 |
| `BenchDataFrameSort10k` | 7.7 ms | 7.7 ms | 29.8 MB/s | 776.8 KB | 54 |
| `BenchParquetReadSnappy10k` | 7.7 ms | 8.3 ms | 5.3 MB/s | 1.0 MB | 278 |
| `BenchParquetProjectedRead10k` | 4.7 ms | 5.0 ms | 8.7 MB/s | 423.0 KB | 139 |
| `BenchDataFrameFilterByMask100k` | 5.9 ms | 6.0 ms | 388.0 MB/s | 660.3 KB | 26 |
| `BenchDataFrameToCsv10k` | 5.0 ms | 4.9 ms | 45.3 MB/s | 256.0 KB | 14 |
| `BenchParquetWriteZstd100k` | 488.2 ms | 497.5 ms | 5.5 MB/s | 31.8 MB | 1,619 |
| `BenchParquetReadDict100k` | 110.0 ms | 109.6 ms | 2.3 MB/s | 12.2 MB | 1,245 |
| `BenchParquetPushdownSkip` | 6.1 ms | 6.4 ms | 46.4 MB/s | 623.9 KB | 1,491 |
| `BenchSnappyVsZstd` | 70.5 ms | 71.6 ms | 7.6 MB/s | 5.3 MB | 718 |

## Development

```bash
lin fetch .
lin fmt --check .
lin check --deny-warnings .
lin test --no-cache -v .
lin test --no-cache --race -v .
lin bench . --samples 5 --time 200ms
```

## Known Limitations

- **Flat column model**: Parquet reader/writer targets flat tabular schemas; nested Dremel `LIST`, `MAP`, and `STRUCT` repetition levels are not implemented.
- **Pure-Lin compression dependencies**: `dataframe` depends on 3 pure-Lin registry compression packages (`lin-community/gzip`, `lin-community/zstd-pure`, `lin-community/lz4`) while remaining 100% `[pure]` with zero FFI.
- **RowGroup-level pushdown**: `ParquetPredicate` prunes entire RowGroups via column `Statistics` (`min_value` / `max_value` / `null_count`); surviving RowGroups may still include non-matching rows and can be refined with `DataFrame.Filter` / `FilterByMask`.

## License

Apache-2.0 — see [LICENSE](LICENSE).
