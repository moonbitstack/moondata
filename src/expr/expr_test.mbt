///|
test "constant folding simplifies literal expressions" {
  let e = @expr.lit_i64(2L).add(@expr.lit_i64(3L)).mul(@expr.lit_i64(4L))
  inspect(@expr.fold_expr(e) == @expr.lit_i64(20L), content="true")
  let b = @expr.lit_bool(true).and_(@expr.lit_bool(false).not_())
  inspect(@expr.fold_expr(b) == @expr.lit_bool(true), content="true")
}

///|
test "optimizer pushes predicates and prunes unused scan columns" {
  let df = @col.DataFrame::new([
    @col.Series::from_str("region", ["east", "west"]),
    @col.Series::from_f64("sales", [10.0, 20.0]),
    @col.Series::from_str("unused", ["a", "b"]),
  ])
  let lf = @expr.LazyFrame::from_df(df)
    .mutate([@expr.col("sales").mul(@expr.lit_f64(2.0)).alias_("double_sales")])
    .filter(@expr.col("region").eq(@expr.lit_str("east")))
    .select([@expr.col("double_sales")])
  let opt_text = lf.explain(optimized=true)
  // `unused` must be pruned from Scan, and `region` + `sales` kept.
  inspect(!opt_text.contains("unused"), content="true")
  inspect(opt_text.contains("sales"), content="true")
  inspect(opt_text.contains("region"), content="true")
}
