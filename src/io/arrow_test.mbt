///|
test "Apache Arrow Feather v2 round-trip and align64" {
  assert_eq(@io.align64(0), 0)
  assert_eq(@io.align64(1), 64)
  assert_eq(@io.align64(64), 64)
  assert_eq(@io.align64(65), 128)
  let opts = @io.ArrowOptions::resolve(compress=true, alignment=32)
  assert_eq(opts.compress, true)
  assert_eq(opts.alignment, 64)
  let df = @col.DataFrame::new([
    @col.Series::from_i64_opt("id", [Some(1L), None, Some(3L)]),
    @col.Series::from_f64("v", [1.5, 2.5, 3.5]),
    @col.Series::from_str("s", ["a", "b", "c"]),
  ])
  let feather = @io.write_feather(df, options=opts)
  assert_eq(@io.read_feather(feather[:]), df)
}

///|
test "Parquet v2 DataPageV2 ByteStreamSplit and DeltaBinaryPacked" {
  let opts = @io.ParquetOptions::resolve(
    data_page_v2=true,
    byte_stream_split=true,
    compression=Zstd,
  )
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [10L, 20L, 30L, 40L]),
    @col.Series::from_f64_opt("x", [Some(1.25), None, Some(3.75), Some(4.5)]),
    @col.Series::from_f32("y", [0.5F, 1.5F, 2.5F, 3.5F]),
    @col.Series::from_str("tag", ["a", "a", "b", "a"]),
  ])
  let raw = @io.write_parquet(df, options=opts)
  let back = @io.read_parquet(raw[:])
  assert_eq(back.height(), 4)
  assert_eq(back.column("x").get(0), @col.F64(1.25))
  assert_eq(back.column("x").is_null(1), true)
  assert_eq(back.column("y").get(3), @col.F32(3.5F))
  assert_eq(back.column("tag").get(2), @col.Str("b"))

  let seq = [100L, 105L, 112L, 120L, 121L]
  let enc = @io.encode_delta_binary_packed(seq)
  assert_eq(@io.decode_delta_binary_packed(enc[:]), seq)
}

///|
test "JsonOptions max_line_bytes enforces Exceeded in ndjson" {
  let opts = @io.JsonOptions::resolve(max_line_bytes=16)
  let ok_nd = "{\"a\":1}\n{\"a\":2}\n"
  assert_eq(@io.read_ndjson(ok_nd, options=opts).height(), 2)
  let bad_nd = "{\"a\":\"this line is definitely longer than sixteen bytes\"}\n"
  let res = Ok(@io.read_ndjson(bad_nd, options=opts)) catch {
    @col.Exceeded(..) => Err("exceeded")
    _ => Err("other")
  }
  assert_eq(res is Err("exceeded"), true)
}
