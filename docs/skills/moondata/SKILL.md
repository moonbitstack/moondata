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

## Dataset carriers, load policies, splits, samplers, and loaders

- `moondata/dataset`: `LoadPolicy::{Eager, Lazy(cache_limit~), OnDemand}`, zero-retention `with_item`/`with_batch`, O(1) `CowDataset::fork` and column-level `CowFrame`, plus `TabularDataset`, `RelationalDataset`, `ShardedDataset`, `TrajectoryDataset`, and `CaseDataset`.
- `moondata/split`: `k_fold`, `stratified_k_fold`, `group_k_fold`, `stratified_group_k_fold`, `time_series_split(gap~)`, `leave_one_out`, `train_val_test_split`.
- `moondata/sample`: `SequentialSampler`, `RandomSampler`, `DistributedSampler`, `WeightedRandomSampler`, `StratifiedBatchSampler`, `BucketByLengthSampler`, `EpisodicSampler`.
- `moondata/pipe`: lazy `DataPipe` (with `cache`/`ephemeral`), `FrameTransform`/`Collate`, and checkpointable `DataLoader` (`LoaderConfig::resolve`, `with_next_batch`, `state`/`resume_from`).

```moonbit
test "LoadPolicy, CowDataset, time_series_split, and DataLoader" {
  let lazy_ds = @moondata.StorageDataset::new(
    6,
    fn(i) { i * 10 },
    policy=Lazy(cache_limit=2),
  )
  assert_eq(lazy_ds[0], 0)
  assert_eq(lazy_ds[1], 10)
  assert_eq(lazy_ds[2], 20)
  assert_eq(lazy_ds.cached_count(), 2)

  let base = @moondata.ArrayDataset::new([10, 20, 30])
  let a = @moondata.CowDataset::new(base.as_dataset())
  let b = a.fork()
  b[1] = 99
  assert_eq(a[1], 20)

  let folds = @moondata.time_series_split(20, n_splits=3, gap=2)
  assert_true(folds[0].train[folds[0].train.length() - 1] + 2 < folds[0].val[0])

  let loader = @moondata.DataLoader::new(
    lazy_ds.as_dataset(),
    @moondata.SequentialSampler::new(6),
    @moondata.identity_collate(),
    config=@moondata.LoaderConfig::resolve(batch_size=4),
  )
  assert_eq(loader.with_next_batch(fn(batch) { batch.length() }), Some(4))
  let saved = loader.state()
  let loader2 = @moondata.DataLoader::new(
    lazy_ds.as_dataset(),
    @moondata.SequentialSampler::new(6),
    @moondata.identity_collate(),
    config=@moondata.LoaderConfig::resolve(batch_size=4),
  )
  loader2.resume_from(saved)
  assert_eq(loader2.collect_epoch().length(), 1)
}
```
