///|
test "optimizer invariance and chunked execution match unoptimized collect" {
  let df = @col.DataFrame::new([
    @col.Series::from_str("region", ["east", "west", "east", "south"]),
    @col.Series::from_f64("sales", [10.0, 25.0, 15.0, 30.0]),
    @col.Series::from_str("extra", ["x", "y", "z", "w"]),
  ])
  let lf = @expr.LazyFrame::from_df(df)
    .mutate([@expr.col("sales").mul(@expr.lit_f64(1.1)).alias_("net")])
    .filter(@expr.col("region").eq(@expr.lit_str("east")))
    .select([@expr.col("region"), @expr.col("net")])

  let unopt = @exec.collect(lf, optimize=false)
  let opt = @exec.collect(lf, optimize=true)
  let chunked = @exec.collect_chunked(lf, chunk_size=2)
  inspect(opt == unopt, content="true")
  inspect(chunked == unopt, content="true")
  inspect(opt.height(), content="2")
}

///|
test "all six join modes, sort, group_by, windows, and pivot" {
  let left = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 2L, 3L]),
    @col.Series::from_str("lval", ["a", "b", "c"]),
  ])
  let right = @col.DataFrame::new([
    @col.Series::from_i64("id", [2L, 3L, 4L]),
    @col.Series::from_str("rval", ["x", "y", "z"]),
  ])
  let lf_l = @expr.LazyFrame::from_df(left)
  let lf_r = @expr.LazyFrame::from_df(right)

  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Inner),
    ).height(),
    content="2",
  )
  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Left),
    ).height(),
    content="3",
  )
  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Right),
    ).height(),
    content="3",
  )
  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Full),
    ).height(),
    content="4",
  )
  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Semi),
    ).height(),
    content="2",
  )
  inspect(
    @exec.collect(
      lf_l.join(lf_r, left_on=["id"], right_on=["id"], how=@expr.Anti),
    ).height(),
    content="1",
  )

  let sales = @col.DataFrame::new([
    @col.Series::from_str("grp", ["a", "a", "b", "b"]),
    @col.Series::from_f64("amt", [10.0, 20.0, 5.0, 15.0]),
  ])
  let grouped = @exec.collect(
    @expr.LazyFrame::from_df(sales)
    .summarise(["grp"], [
      @expr.col("amt").sum().alias_("total"),
      @expr.col("amt").mean().alias_("avg"),
      @expr.col("amt").count().alias_("cnt"),
    ])
    .arrange([@expr.SortKey::desc("total")]),
  )
  inspect(grouped.height(), content="2")
  inspect(grouped.column("grp").get(0) == @col.Str("a"), content="true")
  inspect(grouped.column("total").get(0) == @col.F64(30.0), content="true")

  let windowed = @exec.collect(
    @expr.LazyFrame::from_df(sales).with_columns([
      @expr.col("amt").sum().over(["grp"]).alias_("grp_sum"),
      @expr.when(
        @expr.col("amt").gt(@expr.lit_f64(12.0)),
        then_expr=@expr.lit_str("high"),
        otherwise_expr=@expr.lit_str("low"),
      ).alias_("tier"),
    ]),
  )
  inspect(windowed.column("grp_sum").get(0) == @col.F64(30.0), content="true")
  inspect(windowed.column("grp_sum").get(2) == @col.F64(20.0), content="true")
  inspect(windowed.column("tier").get(1) == @col.Str("high"), content="true")

  let wide_src = @col.DataFrame::new([
    @col.Series::from_str("item", ["x", "x", "y"]),
    @col.Series::from_str("q", ["q1", "q2", "q1"]),
    @col.Series::from_f64("v", [1.0, 2.0, 3.0]),
  ])
  let wide = @exec.collect(
    @expr.LazyFrame::from_df(wide_src).pivot_wider(
      index=["item"],
      columns="q",
      values="v",
    ),
  )
  inspect(wide.width(), content="3")
  let long = @exec.collect(
    @expr.LazyFrame::from_df(wide).melt(id_cols=["item"], value_cols=[
      "q1", "q2",
    ]),
  )
  inspect(long.height(), content="4")
}
