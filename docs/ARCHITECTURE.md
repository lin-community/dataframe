# dataframe Architecture

`lin-community/dataframe` (`v0.3.2`, `Lin >= 0.22.0`, Apache-2.0, `[pure]`) is a pure-Lin columnar analytics library providing nullable `Series`, `DataFrame`, CSV/NDJSON codecs, and an Apache Parquet Pro reader/writer with zero FFI.

## 1. DAG Layering & Dependencies

External registry dependencies (all `[pure]`, zero FFI):
- `lin-community/gzip >=0.3.3` (RFC 1952 Gzip compression for Parquet pages)
- `lin-community/lz4 >=0.1.1` (LZ4_RAW block compression for Parquet pages)
- `lin-community/zstd-pure >=0.2.6` (Zstd compression for Parquet pages)

Internal acyclic module layering (`src/`):
1. **Error & Wire Primitives**: `error.lin`, `wire.lin`, `thrift.lin` (`TCompactProtocol` encoder/decoder with ZigZag varints, field delta encoding, and 64-level nesting depth guard).
2. **Vectorized Kernels**: `simd_ops.lin`, `simd_agg.lin`, `simd_agg_i64.lin` (`core.simd` `F64x2` / `U8x16` aggregations, SWAR mask popcount, zero-alloc `*Into` primitives).
3. **Columnar `Series` Layer**: `series.lin`, `series_builders.lin`, `series_views.lin`, `series_ops.lin` (typed `Int64`, `Float64`, `Bool`, `Utf8`, `Binary` buffers + explicit `List[Bool]` validity bitmaps; unboxed single-pass `Sum`, `Mean`, `Std`, `Min`, `Max`, `Slice`, `Take`).
4. **Tabular `DataFrame` Layer**: `dataframe.lin`, `dataframe_ops.lin`, `dataframe_fast.lin`, `dataframe_fast_sort.lin`, `dataframe_fast_join.lin`, `dataframe_groupby_csv.lin`, `dataframe_io.lin`, `dataframe_ndjson.lin` (O(1) column-name index map, streaming typed hash `GroupBy.Agg`, linked hash `InnerJoinOn`/`LeftJoinOn`, monomorphized ping-pong merge sort `SortBy`, SIMD `U8x16` CSV parser with single-pass type inference, NDJSON codec).
5. **Apache Parquet Pro Codec**: `parquet.lin`, `parquet_thrift.lin`, `parquet_thrift_meta.lin`, `parquet_codec.lin`, `parquet_snappy.lin`, `parquet_rle.lin`, `parquet_plain.lin`, `parquet_dict.lin`, `parquet_dict_decode.lin`, `parquet_v2.lin`, `parquet_stats.lin`, `parquet_pushdown.lin`, `parquet_reader.lin`, `parquet_writer.lin` (`PAR1` framing, `DATA_PAGE`, `DICTIONARY_PAGE`, `DATA_PAGE_V2`, `RLE_DICTIONARY`, RowGroup `Statistics`, and `ParquetPredicate` RowGroup pruning).

## 2. Core Contracts & Invariants

- **Column Length & Schema Alignment**: All `Series` within a `DataFrame` have equal row counts and unique column names; structural mutations (`WithColumn`, `Select`, `Drop`, `Rename`) preserve the cached `name -> index` lookup invariant.
- **Unboxed Numeric Execution**: Aggregations, sorting, joins, and filtering operate on typed primitive buffers and validity flags without per-cell `Option`/`Scalar` heap boxing.
- **Zero-Alloc Buffer Reuse (`*Into`)**: `ToCsvInto`, `ToCsvWithInto`, `ToParquetInto`, `ToParquetWithInto`, `FilterIndicesInto`, and `FilterMaskIndicesInto` write into caller-owned buffers.
- **Null Ordering**: `SortBy` is a stable merge sort placing nulls deterministically last regardless of ascending/descending direction.

## 3. Failure Degradation & Security Boundaries

- **Decompression Bomb Protection**: Every Parquet page decoder enforces `ParquetReadOptions.maxRowGroupBytes` (default `256 MiB`) before allocating output buffers for Snappy, Gzip, Zstd, or LZ4_RAW pages.
- **Thrift Depth & Truncation Guards**: `TCompactProtocol` enforces a hard 64-level nested struct/container depth limit and bounds-checks every varint, length prefix, and `PAR1` footer offset before decoding.
- **Adversarial Input Testing**: `parquet_adversarial_test.lin`, `parquet_pro_test.lin`, and `parquet_pushdown_test.lin` verify malformed headers, truncated footers, corrupt dictionary indices, invalid RLE bit widths, and oversized page claims fail closed with typed errors.

## 4. Explicit Non-Goals

- **Nested Dremel Parquet Schemas**: Reader/writer targets flat tabular columns; nested `LIST`, `MAP`, and `STRUCT` repetition levels are out of scope.
- **Row-Level Parquet Filtering**: `ParquetPredicate` prunes whole RowGroups using column `Statistics` (`min_value`, `max_value`, `null_count`); surviving RowGroups must still be refined with `DataFrame.Filter` or `FilterByMask` for exact row semantics.
- **Distributed / Lazy Query Planning**: `dataframe` is an eager single-node in-memory library, not a distributed SQL optimizer or out-of-core shuffle engine.
