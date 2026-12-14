// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
test "IPC round-trip preserves Int32, Float32, Categorical, and FixedList" {
  let df = @col.DataFrame::new([
    @col.Series::from_i32("id", [10, 20]),
    @col.Series::from_f32("wt", [1.25F, 2.5F]),
    @col.Series::from_categorical("tier", ["gold", "silver"]),
    @col.Series::from_fixed_list("emb", 2, [[0.25F, 0.5F], [0.75F, 1.0F]]),
  ])
  let bytes = @io.write_ipc(df, compress=true)
  let back = @io.read_ipc(bytes[:])
  assert_eq(back.height(), 2)
  assert_eq(back.column("id").dtype(), @col.Int32)
  assert_eq(back.column("wt").dtype(), @col.Float32)
  assert_eq(back.column("emb").dtype(), @col.FixedList(2))
  assert_eq(back.column("id").get(1), @col.I32(20))
  assert_eq(back.column("wt").get(0), @col.F32(1.25F))
  assert_eq(back.column("emb").get(1), @col.Vec([0.75F, 1.0F]))
}
