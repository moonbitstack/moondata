///|
test "load policies: Eager, bounded Lazy LRU, and OnDemand with defer release" {
  let eager = @dataset.StorageDataset::new(4, fn(i) { i * 10 }, policy=Eager)
  assert_eq(eager.load_count(), 4)
  assert_eq(eager.cached_count(), 4)
  assert_eq(eager[2], 20)
  assert_eq(eager.load_count(), 4)

  let lazy_ds = @dataset.StorageDataset::new(
    5,
    fn(i) { i * 100 },
    policy=Lazy(cache_limit=2),
  )
  assert_eq(lazy_ds.load_count(), 0)
  assert_eq(lazy_ds[0], 0)
  assert_eq(lazy_ds[1], 100)
  assert_eq(lazy_ds.cached_count(), 2)
  assert_eq(lazy_ds[0], 0) // touches 0 so 1 becomes LRU
  assert_eq(lazy_ds.load_count(), 2)
  assert_eq(lazy_ds[2], 200) // evicts 1
  assert_eq(lazy_ds.cached_count(), 2)
  assert_eq(lazy_ds[1], 100) // reloaded
  assert_eq(lazy_ds.load_count(), 4)
  lazy_ds.evict_cache()
  assert_eq(lazy_ds.cached_count(), 0)

  let od = @dataset.StorageDataset::new(3, fn(i) { i + 1 }, policy=OnDemand)
  assert_eq(od.load_count(), 0)
  let doubled = od.with_item(2, fn(v) { v * 2 })
  assert_eq(doubled, 6)
  assert_eq(od.cached_count(), 0)
  assert_eq(od.load_count(), 1)
  let sum = od.with_batch([0, 1, 2], fn(xs) {
    let mut acc = 0
    for x in xs {
      acc = acc + x
    }
    acc
  })
  assert_eq(sum, 6)
  assert_eq(od.cached_count(), 0)
  assert_eq(od.load_count(), 4)
  let raised = try {
    let _ : Int32 = od.with_item(0, _v => raise @col.Broken("boom"))
    false
  } catch {
    @col.Broken(_) => true
    _ => false
  }
  assert_true(raised)
  assert_eq(od.cached_count(), 0)
}

///|
test "CowDataset fork isolation and CowFrame column-level copy-on-write" {
  let base = @dataset.ArrayDataset::new([10, 20, 30, 40])
  let parent = @dataset.CowDataset::new(base.as_dataset())
  assert_eq(parent.is_shared(), false)
  assert_eq(parent.cow_dirty_count(), 0)
  let child = parent.fork()
  assert_true(parent.is_shared())
  assert_true(child.is_shared())
  child[1] = 200
  parent[3] = 400
  assert_eq(child[1], 200)
  assert_eq(parent[1], 20)
  assert_eq(parent[3], 400)
  assert_eq(child[3], 40)
  assert_eq(base[1], 20)
  assert_eq(base[3], 40)
  let flat = child.compact()
  assert_eq(flat.to_array(), [10, 200, 30, 40])

  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 2L, 3L]),
    @col.Series::from_f64("x", [1.0, 2.0, 3.0]),
  ])
  let cf1 = @dataset.CowFrame::new(df)
  let cf2 = cf1.fork()
  let cf3 = cf2.patch_cell("x", 1, @col.F64(99.0))
  assert_eq(cf3.dirty_columns(), ["x"])
  assert_eq(cf1.dirty_columns(), [])
  assert_eq(cf3.to_frame().column("x").get(1), @col.F64(99.0))
  assert_eq(cf1.to_frame().column("x").get(1), @col.F64(2.0))
}

///|
test "SubsetDataset nested slicing and TabularDataset roles" {
  let base = @dataset.ArrayDataset::new([0, 10, 20, 30, 40])
  let sub = @dataset.SubsetDataset::new(base.as_dataset(), [4, 2, 0, 3])
  let inner = sub[1:3]
  assert_eq(inner.length(), 2)
  assert_eq(inner[0], 20)
  assert_eq(inner[1], 0)

  let df = @col.DataFrame::new([
    @col.Series::from_f64("f1", [1.0, 2.0]),
    @col.Series::from_f64("f2", [3.0, 4.0]),
    @col.Series::from_f64("y", [0.0, 1.0]),
  ])
  let roles = @dataset.ColumnRoles::new(features=["f1", "f2"], targets=["y"])
  let td = @dataset.TabularDataset::new(df, roles~)
  let x = td.feature_matrix()
  assert_eq(x.shape(), [2, 2])
  assert_eq(td.target_array(), [0.0, 1.0])
}

///|
test "RelationalDataset cycle check and point-in-time cutoff_time anti-leakage" {
  let users = @col.DataFrame::new([@col.Series::from_i64("uid", [1L, 2L])])
  let events = @col.DataFrame::new([
    @col.Series::from_i64("uid", [1L, 1L, 2L]),
    @col.Series::from_timestamps("ts", [100L, 250L, 150L]),
    @col.Series::from_f64("amt", [10.0, 99.0, 20.0]),
  ])
  let tables : Map[String, @col.DataFrame] = Map([
    ("users", users),
    ("events", events),
  ])
  let rel = @dataset.RelationalDataset::new(tables, [
    @dataset.RelationEdge::new("users", "uid", "events", "uid", time_col="ts"),
  ])
  assert_eq(rel.topo_order(), ["users", "events"])
  let safe = rel.as_of("events", 200L)
  assert_eq(safe.height(), 2)
  assert_eq(safe.column("amt").get(0), @col.F64(10.0))
  assert_eq(safe.column("amt").get(1), @col.F64(20.0))

  // Cycle rejection
  let cyclic = try {
    let _ = @dataset.RelationalDataset::new(tables, [
      @dataset.RelationEdge::new("users", "uid", "events", "uid"),
      @dataset.RelationEdge::new("events", "uid", "users", "uid"),
    ])
    false
  } catch {
    @col.Malformed(_) => true
    _ => false
  }
  assert_true(cyclic)
}

///|
test "ShardedDataset 64-bit ByteSource, TrajectoryDataset, and CaseDataset" {
  let raw : Bytes = b"AAABBBBCC"
  let src = @slice.BytesSource::of(raw[:])
  let entries = [
    @dataset.ShardEntry::new(0L, 3),
    @dataset.ShardEntry::new(3L, 4),
    @dataset.ShardEntry::new(7L, 2),
  ]
  let ds = @dataset.ShardedDataset::new(
    src,
    entries,
    fn(b) { b.length() },
    policy=OnDemand,
  )
  assert_eq(ds.source_length(), 9L)
  assert_eq(ds.with_item(1, fn(v) { v }), 4)
  assert_eq(ds.cached_count(), 0)
  assert_eq(ds.load_count(), 1)

  let t0 = @dataset.Transition::new([0.0], [1.0], 1.0)
  let t1 = @dataset.Transition::new([1.0], [0.0], 2.0)
  let t2 = @dataset.Transition::new([2.0], [1.0], 3.0, terminated=true)
  let t3 = @dataset.Transition::new([0.0], [0.0], 0.5, truncated=true)
  let td = @dataset.TrajectoryDataset::new([[t0, t1, t2], [t3]], preferences=[
    @dataset.PreferencePair::new("q", "good", "bad", margin=1.0),
  ])
  assert_eq(td.episode_count(), 2)
  assert_eq(td.episode_lengths(), [3, 1])
  assert_eq(td.window_slices(size=2).length(), 2)
  assert_eq(td.ragged_rewards().total_len(), 4)
  assert_eq(td.preferences().length(), 1)

  let cd = @dataset.CaseDataset::new([
    @dataset.EvalCase::new(
      "c1",
      "2+2",
      "4",
      reference_steps=["add"],
      meta=Map([("tag", "math")]),
    ),
  ])
  let js = cd.to_json_string()
  let cd2 = @dataset.CaseDataset::from_json_string(js[:])
  assert_eq(cd.fingerprint(), cd2.fingerprint())
  assert_eq(cd2[0].expected, "4")
}
