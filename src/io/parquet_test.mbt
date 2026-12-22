///|
test "DT19 parquet roundtrip all dtypes nulls and codecs" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64_opt("id", [Some(1L), None, Some(3L), Some(4L)]),
    @col.Series::from_i32("i32", [10, -20, 30, 40]),
    @col.Series::from_f64_opt("val", [Some(1.5), Some(2.5), None, Some(-4.25)]),
    @col.Series::from_f32("f32", [0.5F, 1.5F, 2.5F, 3.5F]),
    @col.Series::from_bool_opt("flag", [
      Some(true),
      Some(false),
      None,
      Some(true),
    ]),
    @col.Series::from_str_opt("text", [
      Some("alpha"),
      Some("alpha"),
      None,
      Some("中文"),
    ]),
    @col.Series::from_dates("d", [19723, 19724, 19725, 19726]),
    @col.Series::from_timestamps("ts", [1000L, 2000L, 3000L, 4000L]),
    @col.Series::from_binary("bin", [b"a", b"bc", b"", b"\x01\x02"]),
  ])
  for
    codec in [
      @io.ParquetCompression::Uncompressed,
      @io.ParquetCompression::Snappy,
      @io.ParquetCompression::Gzip,
      @io.ParquetCompression::Zstd,
    ] {
    let opts = @io.ParquetOptions::new(
      compression=codec,
      row_group_size=2,
      dictionary=true,
    )
    let raw = @io.write_parquet(df, options=opts)
    let meta = @io.read_parquet_meta(raw[:])
    assert_eq(meta.num_rows, 4L)
    assert_eq(meta.row_groups.length(), 2)
    let back = @io.read_parquet(raw[:])
    assert_eq(back, df)
    // Column projection
    let proj = @io.read_parquet(raw[:], columns=["id", "text"])
    assert_eq(proj.width(), 2)
    assert_eq(proj.column("id"), df.column("id"))
    assert_eq(proj.column("text"), df.column("text"))
  }
}

///|
test "DT19 parquet row-group min/max pruning" {
  let ids : Array[Int64] = []
  let xs : Array[Double] = []
  for i = 0; i < 6; i = i + 1 {
    ids.push((i * 10).to_int64())
    xs.push(i.to_double())
  }
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", ids),
    @col.Series::from_f64("x", xs),
  ])
  let opts = @io.ParquetOptions::new(compression=Uncompressed, row_group_size=2)
  let raw = @io.write_parquet(df, options=opts)
  let meta = @io.read_parquet_meta(raw[:])
  assert_eq(meta.row_groups.length(), 3)
  assert_eq(meta.row_groups[0].columns[0].min, Some(@col.I64(0L)))
  assert_eq(meta.row_groups[0].columns[0].max, Some(@col.I64(10L)))
  assert_eq(meta.row_groups[2].columns[0].min, Some(@col.I64(40L)))
  assert_eq(meta.row_groups[2].columns[0].max, Some(@col.I64(50L)))
  // Predicate Gt(id, 35) skips row groups 0 (max=10) and 1 (max=30).
  let pruned = @io.read_parquet(raw[:], predicate=Gt("id", @col.I64(35L)))
  assert_eq(pruned.height(), 2)
  assert_eq(pruned.column("id").get(0), @col.I64(40L))
  assert_eq(pruned.column("id").get(1), @col.I64(50L))
  // Predicate Eq(id, 25) skips rg0=[0,10] and rg2=[40,50], keeps rg1=[20,30].
  let eq_res = @io.read_parquet(raw[:], predicate=Eq("id", @col.I64(25L)))
  assert_eq(eq_res.height(), 2)
  assert_eq(eq_res.column("id").get(0), @col.I64(20L))
  // Predicate Lt(id, -5) skips all 3 row groups.
  let empty_res = @io.read_parquet(raw[:], predicate=Lt("id", @col.I64(-5L)))
  assert_eq(empty_res.height(), 0)
}

///|
test "DT21 streaming scan_csv scan_parquet and sink_*" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 2L, 3L, 4L, 5L]),
    @col.Series::from_f64("v", [10.0, 20.0, 30.0, 40.0, 50.0]),
  ])
  let pq = @io.write_parquet(
    df,
    options=@io.ParquetOptions::new(compression=Zstd, row_group_size=2),
  )
  let pq_src = @slice.BytesSource::of(pq[:])
  let sf = @io.scan_parquet(pq_src, predicate=Ge("id", @col.I64(3L))).filter(
    @expr.col("v").ge(@expr.lit_f64(40.0)),
  )
  let expected = @exec.collect(
    @expr.LazyFrame::from_df(df).filter(@expr.col("v").ge(@expr.lit_f64(40.0))),
  )
  assert_eq(sf.collect(), expected)

  let pq_sink = @io.BufferSink::new()
  let pq_written = @io.sink_parquet(sf, pq_sink)
  assert_true(pq_written > 0L)
  assert_eq(@io.read_parquet(pq_sink.to_bytes()[:]), expected)

  let nd_sink = @io.BufferSink::new()
  let nd_written = @io.sink_ndjson(sf, nd_sink)
  assert_true(nd_written > 0L)

  let ipc_sink = @io.BufferSink::new()
  let ipc_written = @io.sink_ipc(sf, ipc_sink, compress=true)
  assert_true(ipc_written > 0L)

  let csv_text = @io.write_csv(df)
  let csv_bytes = @utf8.encode(csv_text)
  let csv_src = @slice.BytesSource::of(csv_bytes[:])
  let csv_back = @io.scan_csv(csv_src, chunk_rows=2)
    .filter(@expr.col("id").gt(@expr.lit_i64(2L)))
    .collect()
  assert_eq(csv_back.height(), 3)
  assert_eq(csv_back.column("id").get(0), @col.I64(3L))
}
