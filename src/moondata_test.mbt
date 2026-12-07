///|
test "root facade end-to-end csv -> lazy query -> zstd ipc" {
  let csv = "region,sales\neast,10.0\nwest,20.0\neast,30.0\n"
  let df = @moondata.read_csv(csv)
  let out = @moondata.collect(
    @moondata.LazyFrame::from_df(df)
    .filter(@moondata.col("sales").ge(@moondata.lit_f64(10.0)))
    .summarise(["region"], [@moondata.col("sales").sum().alias_("total")])
    .arrange([@moondata.SortKey::desc("total")]),
  )
  inspect(out.height(), content="2")
  inspect(
    out.column("region").get(0) == @moondata.Scalar::Str("east"),
    content="true",
  )
  let bytes = @moondata.write_ipc(out, compress=true)
  inspect(@moondata.read_ipc(bytes) == out, content="true")
}
