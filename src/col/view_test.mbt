///|
test "DT18 Series and DataFrame as_ndarray_view" {
  let sf64 = @col.Series::from_f64("a", [1.0, 2.0, 3.0])
  let v64 = sf64.as_ndarray_view()
  assert_eq(v64.shape(), [3])
  assert_eq(v64.dtype(), @moonvec.F64)
  assert_eq(v64.to_doubles(), [1.0, 2.0, 3.0])

  let sf32 = @col.Series::from_f32("b", [0.5F, 1.5F, -2.5F])
  let v32 = sf32.as_ndarray_view()
  assert_eq(v32.shape(), [3])
  assert_eq(v32.dtype(), @moonvec.F32)
  assert_eq(v32.to_doubles(), [0.5, 1.5, -2.5])

  let df = @col.DataFrame::new([
    sf64,
    @col.Series::from_f64("c", [4.0, 5.0, 6.0]),
  ])
  let single = df.as_ndarray_view(cols=["a"])
  assert_eq(single.shape(), [3])
  let mat = df.as_ndarray_view()
  assert_eq(mat.shape(), [3, 2])

  let null_s = @col.Series::from_f64_opt("n", [Some(1.0), None])
  let mut rejected = false
  ignore(null_s.as_ndarray_view()) catch {
    @col.TypeMismatch(_) => rejected = true
    _ => ()
  }
  assert_true(rejected)
}
