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

## Performance Benchmarks (Apple M6, `Lin 0.22.0-rc.1 --opt speed`)

Measured back-to-back on Apple M6 (`aarch64-macos`, `Lin 0.22.0-rc.1 --opt speed`, with upgraded `gzip 0.3.3`, `lz4 0.1.5`, `zstd-pure 0.2.6`):

| Workload | `v0.2.7` (before) | `v0.3.0` (after) | Speedup | Python ref |
| :--- | ---: | ---: | ---: | ---: |
| `GroupBy(Utf8).Agg` (100k × 5 aggs) | `37.64 ms` | `5.59 ms` | **6.7×** | `12.22 ms` (**2.19× faster**) |
| `DataFrame.InnerJoin(I64)` (20k × 20k) | `22.44 ms` | `3.55 ms` | **6.3×** | - |
| `GroupBy(Int64).Agg` (20k high-card) | `14.34 ms` | `2.51 ms` | **5.7×** | - |
| `DataFrame.Slice` (50k × 3) | `2.34 ms` | `0.501 ms` | **4.7×** | - |
| `Series.Std` (100k F64) | `0.106 ms` | `0.026 ms` | **4.0×** | - |
| `DataFrame.SortBy(F64)` (20k × 3) | `9.33 ms` | `2.58 ms` | **3.6×** | `1.75 ms` (indices only) |
| `DataFrame.FromCsv` (20k × 3) | `11.85 ms` | `3.61 ms` | **3.3×** | `5.81 ms` (**1.61× faster**) |
| `DataFrame.FilterByMask` (100k × 3) | `3.95 ms` | `2.27 ms` | **1.74×** | - |
| `Series.Sum` (100k F64, NEON `F64x2`) | `0.011 ms` | `0.012 ms` | ~1.0× | - |
| `Parquet Zstd Read` (20k × 3) | `2.30 ms` | `2.24 ms` | ~1.03× | - |

Highlights in `v0.3.0`: single-pass streaming typed hash aggregation (`GroupBy.Agg`), zero-bucket-alloc linked hash joins (`InnerJoinOn`/`LeftJoinOn`), monomorphized ping-pong merge sort (`SortBy`), SIMD `F64x2` `Series.Std`, SWAR mask popcount + raw-pointer `FilterMask`/`Take`, `AppendSlice` `Series.Slice`, `U8x16` SIMD columnar CSV parser with single-pass type inference, and zero-alloc `*Into` APIs (`ToCsvInto`, `ToCsvWithInto`, `ToParquetInto`, `ToParquetWithInto`, `FilterIndicesInto`, `FilterMaskIndicesInto`).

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
