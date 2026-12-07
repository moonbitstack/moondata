<div align="center">

<img src="docs/assets/logo.svg" alt="moondata" width="78" height="78" />

# moondata

<p>
<a href="https://moonbitstack.github.io/moondata/">Ledger</a> ·
<a href="https://moonbitstack.github.io/moondata/guide.html">Manual</a> ·
<a href="https://moonbitstack.github.io/moondata/api.html">API</a> ·
<a href="https://mooncakes.io/docs/moonbitstack/moondata">mooncakes</a>
</p>

</div>

Columnar DataFrames, lazy expressions, query optimizer, and CSV/JSON/IPC I/O for MoonBit.

[![license](https://img.shields.io/badge/license-Apache--2.0-2f6f4e)](LICENSE)

`moondata` brings Polars-style lazy queries and R `dplyr`/`tidyr` verbs (`select`, `filter`, `mutate`, `arrange`, `summarise`, `join`, `pivot_wider`, `pivot_longer`/`melt`) to all four MoonBit targets (`wasm`, `wasm-gc`, `js`, `native`) with zero I/O.

```moonbit
test {
  let df = @moondata.read_csv("region,sales\neast,10.0\nwest,25.0\neast,15.0\n")
  let out = @moondata.collect(
    @moondata.LazyFrame::from_df(df)
      .filter(@moondata.col("sales").ge(@moondata.lit_f64(10.0)))
      .summarise(["region"], [@moondata.col("sales").sum().alias_("total")])
      .arrange([@moondata.SortKey::desc("total")]),
  )
  assert_eq(out.height(), 2)
}
```

## Packages

| Package | Role |
|:--|:--|
| `moondata` | Root facade re-exporting core DataFrame, LazyFrame, and I/O types |
| `moondata/col` | Columnar `Series` (`Int64`/`Float64`/`Bool`/`Str`/`Date`/`Timestamp`/`Binary`), `DataFrame`, nulls, rolling/shift/rank, `moonvec` `NDArray` conversion |
| `moondata/expr` | `Expr` AST, `LogicalPlan`, `LazyFrame` (Polars + dplyr/tidyr verbs), constant folding, predicate pushdown, and projection pruning |
| `moondata/exec` | Vectorized evaluator, window `Over(partition_by)`, 6 join modes, `GroupBy`, `PivotWider`/`PivotLonger`, `collect_chunked` |
| `moondata/io` | RFC 4180 CSV/TSV, strict JSON/NDJSON (`moonjson`), and Zstd-compressed columnar binary IPC (`moonvar` + `moonzip`) |

## Example

```bash
moon run src/examples/01-sales-pipeline --target native
```

## Licence

Apache-2.0.
