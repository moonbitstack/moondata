///|
test "group_by_dynamic, ewm_mean, and eval_window_frame" {
  let df = @col.DataFrame::new([
    @col.Series::from_timestamps("ts", [0L, 2_000L, 5_000L, 11_000L]),
    @col.Series::from_f64("v", [10.0, 20.0, 30.0, 40.0]),
  ])
  let res = @exec.group_by_dynamic(df, "ts", every_ms=5_000L, closed=Left, aggs=[
    @expr.col("v").sum().alias_("v_sum"),
  ])
  assert_eq(res.height(), 3)
  assert_eq(res.column("v_sum").get(0), @col.F64(30.0))
  assert_eq(res.column("v_sum").get(1), @col.F64(30.0))
  assert_eq(res.column("v_sum").get(2), @col.F64(40.0))

  let s = @col.Series::from_f64("v", [10.0, 20.0, 30.0])
  let ewm = @exec.ewm_mean(s, alpha=0.5)
  assert_eq(ewm.get(0), @col.F64(10.0))
  assert_eq(ewm.get(1), @col.F64(15.0))
  assert_eq(ewm.get(2), @col.F64(22.5))

  let ord = @col.Series::from_i64("t", [1L, 2L, 3L])
  let rf = @exec.eval_window_frame(
    s,
    ord,
    @expr.WindowFrame::RowsBetween(Preceding(1L), CurrentRow),
    Sum,
  )
  assert_eq(rf.get(0), @col.F64(10.0))
  assert_eq(rf.get(1), @col.F64(30.0))
  assert_eq(rf.get(2), @col.F64(50.0))
}
