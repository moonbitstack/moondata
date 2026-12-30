///|
test "reservoir_sample, weighted_reservoir_sample, and StratifiedReservoir" {
  let items : Array[Int32] = []
  for i = 0; i < 1000; i = i + 1 {
    items.push(i)
  }
  let s1 = @sample.reservoir_sample(items[:], 20, seed=42UL)
  let s2 = @sample.reservoir_sample(items[:], 20, seed=42UL)
  assert_eq(s1.length(), 20)
  assert_eq(s1, s2)

  let w = [1.0, 1000.0, 1.0, 1.0, 1000.0]
  let ws = @sample.weighted_reservoir_sample(
    [0, 1, 2, 3, 4][:],
    w[:],
    2,
    seed=7UL,
  )
  assert_eq(ws.length(), 2)

  let sr : @sample.StratifiedReservoir[Int32] = @sample.StratifiedReservoir::new(
    3,
    seed=9UL,
  )
  for i = 0; i < 20; i = i + 1 {
    sr.push(if i % 2 == 0 { "even" } else { "odd" }, i)
  }
  assert_eq(sr.get("even").length(), 3)
  assert_eq(sr.get("odd").length(), 3)
}
