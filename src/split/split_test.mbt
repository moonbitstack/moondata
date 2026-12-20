///|
fn assert_partition_valid(fold : @split.FoldSplit, n : Int32) -> Unit raise {
  assert_eq(fold.train.length() + fold.val.length(), n)
  let seen : Map[Int32, Bool] = Map([])
  for i in fold.train {
    assert_true(i >= 0 && i < n)
    assert_false(seen.contains(i))
    seen[i] = true
  }
  for i in fold.val {
    assert_true(i >= 0 && i < n)
    assert_false(seen.contains(i))
    seen[i] = true
  }
  assert_eq(seen.length(), n)
}

///|
test "k_fold and stratified_k_fold conservation and determinism" {
  let folds1 = @split.k_fold(10, n_splits=3, shuffle=true, seed=42UL)
  let folds2 = @split.k_fold(10, n_splits=3, shuffle=true, seed=42UL)
  assert_eq(folds1, folds2)
  assert_eq(folds1.length(), 3)
  let val_seen : Map[Int32, Bool] = Map([])
  for f in folds1 {
    assert_partition_valid(f, 10)
    for v in f.val {
      assert_false(val_seen.contains(v))
      val_seen[v] = true
    }
  }
  assert_eq(val_seen.length(), 10)

  let labels : Array[Int32] = [0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1]
  let sfolds = @split.stratified_k_fold(
    labels[:],
    n_splits=3,
    shuffle=true,
    seed=7UL,
  )
  for f in sfolds {
    assert_partition_valid(f, 12)
    let mut ones = 0
    for v in f.val {
      if labels[v] == 1 {
        ones = ones + 1
      }
    }
    assert_eq(ones, 2)
  }
  let rfolds = @split.repeated_stratified_k_fold(
    labels[:],
    n_splits=3,
    n_repeats=2,
    seed=9UL,
  )
  assert_eq(rfolds.length(), 6)
}

///|
test "group_k_fold and stratified_group_k_fold prevent group leakage" {
  let groups : Array[Int32] = [0, 0, 1, 1, 2, 2, 3, 3, 4, 4]
  let labels : Array[Int32] = [0, 1, 0, 0, 1, 1, 0, 1, 0, 1]
  let gfolds = @split.group_k_fold(groups[:], n_splits=3)
  for f in gfolds {
    assert_partition_valid(f, 10)
    let tr_groups : Map[Int32, Bool] = Map([])
    for i in f.train {
      tr_groups[groups[i]] = true
    }
    for v in f.val {
      assert_false(tr_groups.contains(groups[v]))
    }
  }
  let sgfolds = @split.stratified_group_k_fold(
    labels[:],
    groups[:],
    n_splits=3,
    seed=11UL,
  )
  for f in sgfolds {
    assert_partition_valid(f, 10)
    let tr_groups : Map[Int32, Bool] = Map([])
    for i in f.train {
      tr_groups[groups[i]] = true
    }
    for v in f.val {
      assert_false(tr_groups.contains(groups[v]))
    }
  }
}

///|
test "time_series_split enforces strict gap and max_train_size" {
  let folds = @split.time_series_split(20, n_splits=3, gap=2, max_train_size=6)
  assert_eq(folds.length(), 3)
  for f in folds {
    let max_tr = f.train[f.train.length() - 1]
    let min_va = f.val[0]
    assert_true(max_tr + 2 < min_va)
    assert_true(f.train.length() <= 6)
  }
  let loo = @split.leave_one_out(4)
  assert_eq(loo.length(), 4)
  for f in loo {
    assert_partition_valid(f, 4)
    assert_eq(f.val.length(), 1)
  }
  let ds = @dataset.ArrayDataset::new([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
  let (tr_s, va_s) = folds[0].subset_pair(ds.as_dataset())
  assert_eq(tr_s.length(), folds[0].train.length())
  assert_eq(va_s.length(), folds[0].val.length())

  let (tr, va, te) = @split.train_val_test_split(
    20,
    val_ratio=0.2,
    test_ratio=0.2,
    seed=3UL,
  )
  assert_eq(tr.length() + va.length() + te.length(), 20)
}
