<div align="center">

<img src="docs/assets/logo.svg" alt="moondata" width="88" height="88" />

# moondata

Columnar DataFrames, lazy expressions, a query optimizer, and CSV/JSON/IPC codecs for MoonBit.

<p>
<a href="https://moonbitstack.github.io/moondata/"><b>Ledger</b></a> ·
<a href="https://moonbitstack.github.io/moondata/guide.html">Manual</a> ·
<a href="https://moonbitstack.github.io/moondata/api.html">Register</a> ·
<a href="https://mooncakes.io/docs/moonbitstack/moondata">mooncakes</a>
</p>

</div>

---

Typed columns on one side, plans on the other. `moondata` reads a table into columnar `Series`, holds every transformation as a lazily-built plan, and materialises only when you ask — after constant folding, predicate pushdown and projection pruning have had their turn. It works the same on `wasm`, `wasm-gc`, `js` and `native`, and it never opens a file, a socket or a clock: bytes go in, bytes come out.

- **Seven physical column types** — `Int64`, `Float64`, `Bool`, `Str`, `Date`, `Timestamp`, `Binary` — each with an explicit validity bitmap, so `null` is a fact about a cell rather than a sentinel value. Null-aware aggregation, rolling windows, `shift`, `rank`, and a conversion to `moonvec` `NDArray`.
- **A plan you can read** — `filter`, `select`, `mutate`, `summarise`, `arrange`, `join`, `pivot_wider`, `pivot_longer`. `explain(optimized=false/true)` prints the plan before and after the optimizer folds constants and prunes columns.
- **Execution** — six join modes, `over(partition_by)` windows, group-by aggregation, wide/long pivots, and `collect_chunked` for frames that do not fit in one piece.
- **Codecs** — RFC 4180 CSV and TSV (quoted fields with embedded newlines included), strict JSON and NDJSON, and a Zstd-compressed columnar IPC frame whose decoder works inside a byte ceiling.

## Example

```mbt
test {
  let df = @moondata.read_csv("region,sales\neast,10.0\nwest,25.0\neast,15.0\n")
  let out = @moondata.collect(
    @moondata.LazyFrame::from_df(df)
      .filter(@moondata.col("sales").ge(@moondata.lit_f64(10.0)))
      .summarise(["region"], [@moondata.col("sales").sum().alias_("total")])
      .arrange([@moondata.SortKey::desc("total")]),
  )
  assert_eq(out.height(), 2)
  assert_eq(out.width(), 2)
}
```

Ask the same frame for its plan and it answers in text:

```mbt
test {
  let df = @moondata.read_csv("id,v\n1,10\n2,20\n")
  let lf = @moondata.LazyFrame::from_df(df).filter(@moondata.col("v").gt(@moondata.lit_i64(10L)))
  assert_true(lf.explain(optimized=true).length() > 0)
}
```

## Packages

| Package | Role |
|:--|:--|
| `moondata` | Facade over the four packages below: readers, writers, `col`, `lit_*`, `collect` |
| `moondata/col` | `Series`, `DataFrame`, `DType`, `Scalar`, `Schema`, validity bitmaps, rolling/shift/rank, `moonvec` bridge |
| `moondata/expr` | `Expr` AST, `LogicalPlan`, `LazyFrame` verbs, constant folding, predicate pushdown, projection pruning |
| `moondata/exec` | Vectorised evaluation, `Over` windows, six joins, `GroupBy`, pivots, `collect_chunked` |
| `moondata/io` | RFC 4180 CSV/TSV (`mooncsv`), JSON/NDJSON, Zstd columnar IPC (`moonvar/fixed`) with a decode ceiling |
| `moondata/sql` | SQL `DataFrame` bridge (`from_rows`, `to_value_rows`, `read_sql`, `write_sql`) over `moondb` |
| `moondata/laws` | Formal `moon prove` invariants (`slice_end_bound`, `categorical_code_valid`, `fixed_list_dim_guard`, `ipc_budget_valid`) |

## Conformance

- **Formal proofs (`moon prove src/laws`)**: verified with Z3 on every Linux CI run.
- **CSV & IPC codecs**: CSV/TSV delegates to `moonbitstack/mooncsv`; IPC uses `moonbitstack/moonvar/fixed` and `moonvar/leb128` across all dtypes (`Int32`, `Int64`, `Float32`, `Float64`, `Bool`, `Str`, `Date`, `Timestamp`, `Binary`, `Categorical`, `FixedList`).

## Running the example

```bash
moon run src/examples/01-sales-pipeline --target native
moon run src/examples/02-model-bridge --target native
```

## Schema & moonmodel bridge

`Schema::to_model` / `Schema::from_model` and `DataFrame::to_model` / `DataFrame::validate_model` in `@col` (`moondata/col`) bridge tabular schemas with `moonmodel.Model` (`src/examples/02-model-bridge`):

```mbt
test "Schema and DataFrame moonmodel bridge" {
  let schema = @col.Schema::new([
    @col.Field::new("id", Int64, nullable=false),
    @col.Field::new("name", Str, nullable=true),
  ])
  let model = schema.to_model("ItemRow")
  assert_eq(@col.Schema::from_model(model), schema)
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L]),
    @col.Series::from_str_opt("name", [Some("ok")]),
  ])
  df.validate_model(df.to_model("ItemRow"))
}
```

## Conformance

Schema and algebraic expression invariants are formally proved with `moon prove src/laws` in the parallel `conformance` CI job.

## Licence

Apache-2.0.
