///|
test "DT20 join_asof Backward Forward Nearest with by and tolerance" {
  let trades = @col.DataFrame::new([
    @col.Series::from_str("sym", ["A", "A", "A", "B"]),
    @col.Series::from_i64("t", [5L, 12L, 30L, 15L]),
    @col.Series::from_f64("qty", [1.0, 2.0, 3.0, 4.0]),
  ])
  let quotes = @col.DataFrame::new([
    @col.Series::from_str("sym", ["A", "A", "B"]),
    @col.Series::from_i64("t", [10L, 20L, 10L]),
    @col.Series::from_f64("bid", [100.0, 105.0, 50.0]),
  ])
  // Backward: never leaks future timestamps (t=5 has no prior quote -> null).
  let bwd = @exec.collect(
    @expr.LazyFrame::from_df(trades).join_asof(
      @expr.LazyFrame::from_df(quotes),
      left_on="t",
      right_on="t",
      by=["sym"],
      strategy=Backward,
    ),
  )
  assert_eq(bwd.height(), 4)
  assert_eq(bwd.column("bid").get(0), @col.Null)
  assert_eq(bwd.column("bid").get(1), @col.F64(100.0))
  assert_eq(bwd.column("bid").get(2), @col.F64(105.0))
  assert_eq(bwd.column("bid").get(3), @col.F64(50.0))

  // Tolerance blocks stale matches (A t=30 vs quote t=20, diff=10 > tol=5 -> null).
  let bwd_tol = @exec.collect(
    @expr.LazyFrame::from_df(trades).join_asof(
      @expr.LazyFrame::from_df(quotes),
      left_on="t",
      right_on="t",
      by=["sym"],
      strategy=Backward,
      tolerance=5L,
    ),
  )
  assert_eq(bwd_tol.column("bid").get(1), @col.F64(100.0))
  assert_eq(bwd_tol.column("bid").get(2), @col.Null)

  // Forward matches >= target.
  let fwd = @exec.collect(
    @expr.LazyFrame::from_df(trades).join_asof(
      @expr.LazyFrame::from_df(quotes),
      left_on="t",
      right_on="t",
      by=["sym"],
      strategy=Forward,
    ),
  )
  assert_eq(fwd.column("bid").get(0), @col.F64(100.0))
  assert_eq(fwd.column("bid").get(1), @col.F64(105.0))
  assert_eq(fwd.column("bid").get(2), @col.Null)

  // Nearest matches closest timestamp (A t=12 -> 10, B t=15 -> 10).
  let near = @exec.collect(
    @expr.LazyFrame::from_df(trades).join_asof(
      @expr.LazyFrame::from_df(quotes),
      left_on="t",
      right_on="t",
      by=["sym"],
      strategy=Nearest,
    ),
  )
  assert_eq(near.column("bid").get(0), @col.F64(100.0))
  assert_eq(near.column("bid").get(1), @col.F64(100.0))
  assert_eq(near.column("bid").get(2), @col.F64(105.0))
}

///|
test "DT20 cross join" {
  let l = @col.DataFrame::new([@col.Series::from_i64("a", [1L, 2L])])
  let r = @col.DataFrame::new([@col.Series::from_str("b", ["x", "y", "z"])])
  let res = @exec.collect(
    @expr.LazyFrame::from_df(l).join(
      @expr.LazyFrame::from_df(r),
      left_on=[],
      right_on=[],
      how=Cross,
    ),
  )
  assert_eq(res.height(), 6)
  assert_eq(res.width(), 2)
  assert_eq(res.column("b").get(5), @col.Str("z"))
}

///|
test "DT15 DaskExecutor matches SequentialExecutor across filter project with_columns groupby" {
  let grp : Array[String] = []
  let vals : Array[Double] = []
  for i = 0; i < 64; i = i + 1 {
    grp.push(if i % 3 == 0 { "a" } else if i % 3 == 1 { "b" } else { "c" })
    vals.push(i.to_double())
  }
  let df = @col.DataFrame::new([
    @col.Series::from_str("g", grp),
    @col.Series::from_f64("v", vals),
  ])
  let lf = @expr.LazyFrame::from_df(df)
    .filter(@expr.col("v").ge(@expr.lit_f64(10.0)))
    .with_columns([@expr.col("v").mul(@expr.lit_f64(2.0)).alias_("v2")])
    .group_by_agg(["g"], [@expr.col("v2").sum().alias_("total")])
  let seq = @exec.collect(lf)
  let par = @exec.collect_dask(lf, chunk_size=8, threads=4)
  assert_eq(par, seq)
}

///|
test "DT22 vectorized str and dt expressions with UTF-8 and leap years" {
  let df = @col.DataFrame::new([
    @col.Series::from_str_opt("s", [Some("hello-世界"), Some("moonbit"), None]),
    @col.Series::from_dates("d1", [19782, 19783, 19784]), // 2024-02-29, 2024-03-01, 2024-03-02
    @col.Series::from_dates("d2", [19752, 19782, 19782]), // 2024-01-30, 2024-02-29, 2024-02-29
    @col.Series::from_timestamps("ts", [
      1_709_218_500_000L, 1_709_222_100_000L, 0L,
    ]), // 2024-02-29T14:55:00Z
  ])
  let res = @exec.collect(
    @expr.LazyFrame::from_df(df).select([
      @expr.col("s").str_contains("世界").alias_("has_zh"),
      @expr.col("s").str_starts_with("he").alias_("sw"),
      @expr.col("s").str_ends_with("bit").alias_("ew"),
      @expr.col("s").str_replace("世界", "world").alias_("rep"),
      @expr.col("s").str_len().alias_("slen"),
      @expr.col("s").str_slice(6, end=8).alias_("slc"),
      @expr.col("d1").dt_year().alias_("yr"),
      @expr.col("d1").dt_month().alias_("mo"),
      @expr.col("d1").dt_day().alias_("dy"),
      @expr.col("d1").dt_weekday().alias_("wd"),
      @expr.col("d1").dt_diff(@expr.col("d2"), unit=Day).alias_("ddiff"),
      @expr.col("ts").dt_hour().alias_("hr"),
      @expr.col("ts").dt_truncate(Hour).alias_("trunc_h"),
    ]),
  )
  assert_eq(res.column("has_zh").get(0), @col.Bool(true))
  assert_eq(res.column("has_zh").get(2), @col.Null)
  assert_eq(res.column("sw").get(0), @col.Bool(true))
  assert_eq(res.column("ew").get(1), @col.Bool(true))
  assert_eq(res.column("rep").get(0), @col.Str("hello-world"))
  assert_eq(res.column("slen").get(0), @col.I64(8L))
  assert_eq(res.column("slc").get(0), @col.Str("世界"))
  assert_eq(res.column("yr").get(0), @col.I64(2024L))
  assert_eq(res.column("mo").get(0), @col.I64(2L))
  assert_eq(res.column("dy").get(0), @col.I64(29L))
  assert_eq(res.column("wd").get(0), @col.I64(4L)) // Thursday
  assert_eq(res.column("ddiff").get(0), @col.I64(30L))
  assert_eq(res.column("ddiff").get(1), @col.I64(1L))
  assert_eq(res.column("hr").get(0), @col.I64(14L))
  assert_eq(res.column("trunc_h").get(0), @col.Timestamp(1_709_215_200_000L))
}
