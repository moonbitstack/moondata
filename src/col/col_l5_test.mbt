// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
test "extended dtypes and DataFrame 2D moonvec round-trip" {
  let s_i32 = @col.Series::from_i32("id", [1, 2, 3])
  let s_f32 = @col.Series::from_f32("wt", [1.5F, 2.5F, 3.5F])
  let s_cat = @col.Series::from_categorical("tier", ["a", "b", "a"])
  let s_vec = @col.Series::from_fixed_list("emb", 2, [
    [0.1F, 0.2F],
    [0.3F, 0.4F],
    [0.5F, 0.6F],
  ])
  let df = @col.DataFrame::new([s_i32, s_f32, s_cat, s_vec])
  assert_eq(df.column("id").dtype(), @col.Int32)
  assert_eq(df.column("wt").dtype(), @col.Float32)
  assert_eq(df.column("tier").dtype(), @col.Categorical)
  assert_eq(df.column("emb").dtype(), @col.FixedList(2))

  let nd = df.to_ndarray(cols=Some(["id", "wt"]))
  assert_eq(nd.shape(), [3, 2])
  let back = @col.DataFrame::from_ndarray(["id", "wt"], nd)
  assert_eq(back.height(), 3)
  assert_eq(back.column("wt").get(1), @col.F64(2.5))
}
