///|
test "series constructors, nulls, stats, rolling, shift, rank, and moonvec roundtrip" {
  let s = @col.Series::from_i64_opt("x", [Some(10L), None, Some(30L), Some(20L)])
  inspect(s.len(), content="4")
  inspect(s.null_count(), content="1")
  inspect(s.count(), content="3")
  inspect(s.sum() == @col.I64(60L), content="true")
  inspect(s.mean() == @col.F64(20.0), content="true")
  inspect(s.min() == @col.I64(10L), content="true")
  inspect(s.max() == @col.I64(30L), content="true")

  let filled = s.fill_null(@col.I64(0L))
  inspect(filled.null_count(), content="0")
  let nd = filled.to_ndarray()
  let back = @col.Series::from_ndarray("x", nd)
  inspect(back.sum() == @col.F64(60.0), content="true")

  let nums = @col.Series::from_f64("v", [1.0, 2.0, 3.0, 4.0])
  let rsum = nums.rolling_sum(2)
  inspect(rsum.get(0) == @col.Null, content="true")
  inspect(rsum.get(2) == @col.F64(5.0), content="true")
  let sh = nums.shift(1)
  inspect(sh.get(0) == @col.Null, content="true")
  inspect(sh.get(3) == @col.F64(3.0), content="true")
  let rk = @col.Series::from_i64("r", [30L, 10L, 20L]).rank()
  inspect(rk.get(0) == @col.I64(3L), content="true")
  inspect(rk.get(1) == @col.I64(1L), content="true")
}

///|
test "dataframe construction, selection, slicing, vstack, and describe" {
  let df = @col.DataFrame::new([
    @col.Series::from_str("region", ["east", "west", "east"]),
    @col.Series::from_f64("sales", [10.0, 20.0, 30.0]),
  ])
  inspect(df.height(), content="3")
  inspect(df.width(), content="2")
  let sub = df.select_cols(["sales"]).head(2)
  inspect(sub.height(), content="2")
  inspect(sub.width(), content="1")
  let stacked = df.vstack(df)
  inspect(stacked.height(), content="6")
  let desc = df.describe()
  inspect(desc.height(), content="5")
}
