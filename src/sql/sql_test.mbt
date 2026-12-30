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

///|
test "sql preserves Float32 and Vector round-trip" {
  let df = @col.DataFrame::new([
    @col.Series::from_f32("wt", [1.5F, 2.5F]),
    @col.Series::from_fixed_list("emb", 2, [[0.25F, 0.5F], [0.75F, 1.0F]]),
  ])
  let rows = @sql.to_value_rows(df).map(fn(vals) {
    @moondb.Row::{ columns: ["wt", "emb"], values: vals, }
  })
  let back = @sql.from_rows(["wt", "emb"], rows)
  assert_eq(back.column("wt").dtype(), @col.Float32)
  assert_eq(back.column("emb").dtype(), @col.FixedList(2))
  assert_eq(back.column("emb").get(1), @col.Vec([0.75F, 1.0F]))
}
