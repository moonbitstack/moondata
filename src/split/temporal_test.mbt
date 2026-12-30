///|
test "purged_k_fold and sliding_window_split enforce embargo and gap" {
  let pfolds = @split.purged_k_fold(
    20,
    n_splits=4,
    purge_gap=1,
    embargo_pct=0.05,
  )
  assert_eq(pfolds.length(), 4)
  for f in pfolds {
    for v in f.val {
      for t in f.train {
        assert_eq(t == v, false)
        assert_eq(t == v - 1, false)
        assert_eq(t == v + 1, false)
      }
    }
  }
  let wins = @split.sliding_window_split(
    12,
    train_size=4,
    val_size=2,
    step=2,
    gap=1,
  )
  assert_eq(wins.length(), 3)
  assert_eq(wins[0].train, [0, 1, 2, 3])
  assert_eq(wins[0].val, [5, 6])
}
