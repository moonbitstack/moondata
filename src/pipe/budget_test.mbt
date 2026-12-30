///|
test "PipeBudget enforces byte cap and sample_mux preserves total count" {
  let b = @pipe.PipeBudget::new(100L)
  assert_eq(b.try_reserve(60L), true)
  assert_eq(b.try_reserve(50L), false)
  b.release(30L)
  assert_eq(b.try_reserve(50L), true)

  let p1 = @pipe.DataPipe::from_array([1, 2, 3])
  let p2 = @pipe.DataPipe::from_array([10, 20])
  let mixed = @pipe.sample_mux([p1, p2], [0.7, 0.3], seed=123UL).collect()
  assert_eq(mixed.length(), 5)
}
