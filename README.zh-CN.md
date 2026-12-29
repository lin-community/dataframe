# dataframe

纯 Lin（`[pure]`）列式 `Series`、`DataFrame`、CSV/NDJSON 编解码器与 Apache Parquet Pro 读写库，零 FFI，基于纯 Lin 压缩依赖（`gzip`、`zstd-pure`、`lz4`）。

[English README](README.md)

## 核心特性

- **可空类型列 `Series`**（`src/series.lin`）：
  - 支持 `Int64`、`Float64`、`Bool`、`Utf8`、`Binary` 五种列类型与显式有效性位图（`List[Bool]`）。
  - 汇总统计与切片：`Sum`、`Mean`、`Std`、`Min`、`Max`、`NullCount`、`ValidCount`、`Slice`、`Take`（无逐格 `Option`/`Scalar` 装箱的单遍类型循环）。
- **列式 `DataFrame`**（`src/dataframe.lin`）：
  - 模式与行操作：`Select`、`Drop`、`Rename`、`WithColumn`、`Head`、`Tail`、`Slice`、`Filter`、`FilterByMask`、`SortBy`（单缓冲稳定归并排序，空值置后）。
  - 缓存 `name -> index` 映射实现 O(1) 列查询（`HasColumn`、`Column`）。
  - 分组与连接：`GroupBy` + `Agg`（`Count`、`Sum`、`Mean`、`Min`、`Max`）、`InnerJoin` / `InnerJoinOn`、`LeftJoin` / `LeftJoinOn`。
  - 诊断与导出：`Describe()` 统计摘要表、对齐 ASCII 表格 `ToTableString()`、RFC 4180 **CSV**（`FromCsv` / `ToCsv`）与 **NDJSON**（`FromJsonLines` / `ToJsonLines`）。
- **纯 Lin Apache Parquet Pro 读写器**（`src/thrift.lin`、`src/parquet.lin`、`src/parquet_codec.lin`、`src/parquet_dict.lin`、`src/parquet_v2.lin`、`src/parquet_stats.lin`、`src/parquet_pushdown.lin`、`src/wire.lin`）：
  - 完整 **Apache Thrift Compact Protocol**（`TCompactProtocol`）编解码器（ZigZag 变长整数、字段增量编码、嵌套结构体/列表/映射、64 层递归保护）。
  - 标准 `PAR1` 头尾魔数、`FileMetaData`、`SchemaElement`、`RowGroup`、`ColumnChunk`、`ColumnMetaData`、`PageHeader`（`DATA_PAGE`、`DICTIONARY_PAGE`、`DATA_PAGE_V2`、`INDEX_PAGE`）。
  - **五种压缩算法**：`Uncompressed`（`0`）、`Snappy`（`1`）、`Gzip`（`2`，RFC 1952，经由 `lin-community/gzip`）、`Zstd`（`6`，经由 `lin-community/zstd-pure`）、`Lz4Raw`（`7`，裸块，经由 `lin-community/lz4`），并只读兼容旧 Hadoop `Lz4`（`5`）。所有解压路径均实施分配前与流式有界上限（`maxRowGroupBytes`），防御解压炸弹与伪造页头。
  - **`RLE_DICTIONARY`**（及旧 `PLAIN_DICTIONARY` 只读兼容）：自动对低基数 `Utf8`、`Binary`、`Int64`、`Float64`（读端另支持 `INT32`/`FLOAT`）启用字典编码，低基数字符串列体积可缩小 5×–20×。
  - **`DATA_PAGE_V2`** 读取支持（未压缩 repetition/definition levels + 可选压缩的 `PLAIN` / `RLE_DICTIONARY` 载荷）。
  - **RowGroup `Statistics` 与谓词下推（Predicate Pushdown）**：写出每列块的规范 `min_value`、`max_value`、`null_count`；读端 `ParquetPredicate`（`Eq`、`NotEq`、`Lt`、`LtEq`、`Gt`、`GtEq`、`IsNull`、`IsNotNull`）在解压前直接跳过无关 RowGroup，并可通过 `FromParquetWithStats` / `ReadParquetWithStats` 获取跳过统计。
  - 支持列裁剪（`ParquetReadOptions.Project` / `ProjectWithPredicates`）与每 RowGroup 解压内存硬预算（`maxRowGroupBytes`，默认 256 MiB）。

## 快速上手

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

// 使用 Zstd + RLE_DICTIONARY + RowGroup Statistics 写出 Parquet
let pqBytes = try df.ToParquetWith(dataframe.ParquetWriteOptions{
	compression: .Zstd
	rowGroupSize: 10000
	enableDictionary: true
	writeStatistics: true
})
let loaded = try dataframe.DataFrame.FromParquet(pqBytes)

// 列裁剪 + RowGroup 谓词下推，并查看跳过的 RowGroup 统计
let opts = dataframe.ParquetReadOptions.ProjectWithPredicates(
	["dept", "amount"],
	[dataframe.ParquetPredicate.GtEq("id", .Int64(2))],
)
let res = try dataframe.DataFrame.FromParquetWithStats(pqBytes, opts)
Println(res.frame.ToTableString())
```

## 性能基准（Apple M6，`Lin 0.22.0-rc.1 --opt speed`）

于 Apple M6（`aarch64-macos`，`Lin 0.22.0-rc.1 --opt speed`，依赖同步升级至 `gzip 0.3.3`、`lz4 0.1.5`、`zstd-pure 0.2.6`）同机前后对比实测：

| 测试项 | `v0.2.7`（优化前） | `v0.3.0`（优化后） | 加速比 | Python 参考 |
| :--- | ---: | ---: | ---: | ---: |
| `GroupBy(Utf8).Agg`（10 万行 × 5 聚合） | `37.64 ms` | `5.59 ms` | **6.7×** | `12.22 ms`（**快 2.19×**） |
| `DataFrame.InnerJoin(I64)`（2 万 × 2 万） | `22.44 ms` | `3.55 ms` | **6.3×** | - |
| `GroupBy(Int64).Agg`（2 万高基数） | `14.34 ms` | `2.51 ms` | **5.7×** | - |
| `DataFrame.Slice`（5 万 × 3 列） | `2.34 ms` | `0.501 ms` | **4.7×** | - |
| `Series.Std`（10 万 F64） | `0.106 ms` | `0.026 ms` | **4.0×** | - |
| `DataFrame.SortBy(F64)`（2 万 × 3 列） | `9.33 ms` | `2.58 ms` | **3.6×** | `1.75 ms`（仅索引） |
| `DataFrame.FromCsv`（2 万 × 3 列） | `11.85 ms` | `3.61 ms` | **3.3×** | `5.81 ms`（**快 1.61×**） |
| `DataFrame.FilterByMask`（10 万 × 3 列） | `3.95 ms` | `2.27 ms` | **1.74×** | - |
| `Series.Sum`（10 万 F64，NEON `F64x2`） | `0.011 ms` | `0.012 ms` | ~1.0× | - |
| `Parquet Zstd Read`（2 万 × 3 列） | `2.30 ms` | `2.24 ms` | ~1.03× | - |

`v0.3.0` 核心优化：单遍流式类型哈希聚合（`GroupBy.Agg`）、零桶分配链表哈希连接（`InnerJoinOn`/`LeftJoinOn`）、单态化乒乓归并排序（`SortBy`）、SIMD `F64x2` `Series.Std`、SWAR 掩码计数与裸指针 `FilterMask`/`Take`、`AppendSlice` 批量 `Series.Slice`、`U8x16` SIMD 列式单遍 CSV 解析与类型推断，以及零分配 `*Into` 接口（`ToCsvInto`、`ToCsvWithInto`、`ToParquetInto`、`ToParquetWithInto`、`FilterIndicesInto`、`FilterMaskIndicesInto`）。

## 开发与验证

```bash
lin fetch .
lin fmt --check .
lin check --deny-warnings .
lin test --no-cache -v .
lin test --no-cache --race -v .
lin bench . --samples 5 --time 200ms
```

## 已知限制（Known Limitations）

- **扁平表列模型**：Parquet 读写器面向扁平表结构，暂不支持深嵌套 Dremel `LIST` / `MAP` / `STRUCT` repetition level。
- **纯 Lin 压缩依赖**：`dataframe` 引入 3 个纯 Lin 注册表压缩包（`lin-community/gzip`、`lin-community/zstd-pure`、`lin-community/lz4`），依然保持 100% `[pure]`、零 FFI。
- **RowGroup 级谓词下推**：`ParquetPredicate` 依据列 `Statistics`（`min_value` / `max_value` / `null_count`）跳过不可能命中的整个 RowGroup；保留下来的 RowGroup 内部仍可能包含不满足条件的行，可进一步使用 `DataFrame.Filter` / `FilterByMask` 精确行过滤。

## 许可证

Apache-2.0 — 详见 [LICENSE](LICENSE)。
