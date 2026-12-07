///|
test "csv read and write handles quotes, commas, nulls, and types" {
  let src = "id,name,score,active\n1,\"Alice, A.\",98.5,true\n2,\"Bob \"\"B\"\"\",,false\n"
  let df = @io.read_csv(src)
  inspect(df.height(), content="2")
  inspect(df.width(), content="4")
  inspect(df.column("id").get(0) == @col.I64(1L), content="true")
  inspect(df.column("name").get(0) == @col.Str("Alice, A."), content="true")
  inspect(df.column("name").get(1) == @col.Str("Bob \"B\""), content="true")
  inspect(df.column("score").is_null(1), content="true")
  inspect(df.column("active").get(1) == @col.Bool(false), content="true")

  let csv_out = @io.write_csv(df)
  let roundtrip = @io.read_csv(csv_out)
  inspect(roundtrip == df, content="true")
}

///|
test "json and ndjson roundtrip" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 2L]),
    @col.Series::from_str("city", ["Tokyo", "Osaka"]),
    @col.Series::from_bool("ok", [true, false]),
  ])
  let j = @io.write_json(df)
  inspect(@io.read_json(j) == df, content="true")
  let nd = @io.write_ndjson(df)
  inspect(@io.read_ndjson(nd) == df, content="true")
}

///|
test "ipc raw, zstd compressed, and decompression limit bomb guard" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64_opt("id", [Some(10L), None, Some(30L)]),
    @col.Series::from_f64("val", [1.25, 2.5, 3.75]),
    @col.Series::from_str("tag", ["alpha", "beta", "gamma"]),
    @col.Series::from_bool("flag", [true, false, true]),
  ])
  let raw = @io.write_ipc(df, compress=false)
  inspect(@io.read_ipc(raw) == df, content="true")

  let z = @io.write_ipc(df, compress=true)
  inspect(@io.read_ipc(z) == df, content="true")

  let rejected = Ok(@io.read_ipc(z, limit=8)) catch {
    @col.Exceeded(..) => Err("exceeded")
    _ => Err("other")
  }
  inspect(rejected is Err("exceeded"), content="true")
}
