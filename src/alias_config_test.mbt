// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
test "DataFrame/Series bracket index & slice and CsvOptions::resolve" {
  let s = @moondata.Series::from_i64("id", [10L, 20L, 30L, 40L])
  assert_eq(s[1], I64(20L))
  let sub = s[1:3]
  assert_eq(sub.len(), 2)
  assert_eq(sub[0], I64(20L))
  assert_eq(sub[1], I64(30L))

  let df = @moondata.DataFrame::new([s])
  assert_eq(df["id"][2], I64(30L))

  let opts = @moondata.CsvOptions::resolve(delimiter=';', has_header=false)
  assert_eq(opts.delimiter, ';')
  assert_eq(opts.has_header, false)
  let opts_base = @moondata.CsvOptions::resolve(
    config=opts,
    delimiter='|',
    wins=Base,
  )
  assert_eq(opts_base.delimiter, ';')
}
