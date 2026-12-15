---
name: moondata
description: "Build and query columnar DataFrames with lazy expressions, query optimization, joins, pivots, windows, and CSV/JSON/IPC I/O in MoonBit."
---

# moondata

```moonbit
import {
  "moonbitstack/moondata",
}
```

## Parse CSV and run an optimized lazy query

```moonbit
test {
  let df = @moondata.read_csv("dept,salary\neng,120.0\neng,140.0\nsales,90.0\n")
  let lf = @moondata.LazyFrame::from_df(df)
    .mutate([@moondata.col("salary").mul(@moondata.lit_f64(1.1)).alias_("adjusted")])
    .summarise(["dept"], [@moondata.col("adjusted").mean().alias_("avg")])
    .arrange([@moondata.SortKey::desc("avg")])
  let res = @moondata.collect(lf)
  assert_eq(res.height(), 2)
}
```

## Roundtrip through Zstd-compressed binary IPC

```moonbit
test {
  let df = @moondata.read_json("[{\"id\":1,\"ok\":true},{\"id\":2,\"ok\":false}]")
  let bytes = @moondata.write_ipc(df, compress=true)
  assert_eq(@moondata.read_ipc(bytes) == df, true)
}
```

## Notes

- All packages are zero-I/O and run on `wasm`, `wasm-gc`, `js`, and `native`.
- `collect(lf, optimize=true)` folds constants, fuses and pushes filters, and prunes unused `Scan` columns.
- `read_ipc(..., limit~)` enforces a decompression byte ceiling and raises `Refused::Exceeded` on oversized payloads.
- `DataFrame::to_ndarray(cols?)` and `DataFrame::from_ndarray(names, nd)` convert 2D numeric frames via `moonvec`.
- `@sql.read_sql` / `@sql.write_sql` / `@sql.from_rows` / `@sql.to_value_rows` bridge `DataFrame` with `moondb.AsyncDriver`.
- `@col.Schema::to_model` / `@col.Schema::from_model` and `DataFrame::to_model` / `DataFrame::validate_model` bridge schemas and frames with `@moonmodel.Model` (`src/examples/02-model-bridge`):

```moonbit
test "Schema and DataFrame moonmodel bridge" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 2L]),
    @col.Series::from_str_opt("note", [Some("ok"), None]),
  ])
  let model = df.to_model("Items")
  df.validate_model(model)
  assert_eq(@col.Schema::from_model(model), df.schema())
}
```
