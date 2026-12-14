// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
test "sql from_rows and to_value_rows round-trip" {
  let df = @col.DataFrame::new([
    @col.Series::from_i32("id", [1, 2]),
    @col.Series::from_str("name", ["alice", "bob"]),
    @col.Series::from_f64("score", [9.5, 8.25]),
  ])
  let value_rows = @sql.to_value_rows(df)
  assert_eq(value_rows.length(), 2)
  assert_eq(value_rows[0][0], @moondb.Value::Int(1))
  let rows = value_rows.map(fn(vals) {
    @moondb.Row::{ columns: ["id", "name", "score"], values: vals, }
  })
  let back = @sql.from_rows(["id", "name", "score"], rows)
  assert_eq(back.height(), 2)
  assert_eq(back.column("id").dtype(), @col.Int32)
  assert_eq(back.column("score").get(1), @col.F64(8.25))
}
