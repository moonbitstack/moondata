///|
/// A single train/validation index partition pair.
#derive(Eq, Debug)
pub(all) struct FoldSplit {
  train : Array[Int32]
  val : Array[Int32]
}

///|
/// Project a fold split onto zero-copy `SubsetDataset` train/validation views.
pub fn[T] FoldSplit::subset_pair(
  self : FoldSplit,
  ds : @dataset.Dataset[T],
) -> (@dataset.SubsetDataset[T], @dataset.SubsetDataset[T]) raise @col.Refused {
  (
    @dataset.SubsetDataset::new(ds, self.train),
    @dataset.SubsetDataset::new(ds, self.val),
  )
}

///|
fn shuffle_in_place(items : Array[Int32], seed_key : @key.Key) -> Unit {
  let n = items.length()
  for i = n - 1; i > 0; i = i - 1 {
    let h = seed_key.hash_at(i.to_uint64())
    let j = (h % (i + 1).to_uint64()).to_int()
    let tmp = items[i]
    items[i] = items[j]
    items[j] = tmp
  }
}

///|
fn range_indices(n : Int32) -> Array[Int32] {
  let out : Array[Int32] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    out.push(i)
  }
  out
}

///|
fn folds_from_buckets(buckets : Array[Array[Int32]]) -> Array[FoldSplit] {
  let k = buckets.length()
  let out : Array[FoldSplit] = Array(capacity=k)
  for f = 0; f < k; f = f + 1 {
    let train : Array[Int32] = []
    let val : Array[Int32] = []
    for j = 0; j < k; j = j + 1 {
      if j == f {
        for idx in buckets[j] {
          val.push(idx)
        }
      } else {
        for idx in buckets[j] {
          train.push(idx)
        }
      }
    }
    train.sort()
    val.sort()
    out.push({ train, val, })
  }
  out
}

///|
/// Standard K-Fold split with zero overlap and full index conservation.
pub fn k_fold(
  n : Int32,
  n_splits~ : Int32,
  shuffle~ : Bool = true,
  seed~ : UInt64 = 0UL,
) -> Array[FoldSplit] raise @col.Refused {
  if n < 2 || n_splits < 2 || n_splits > n {
    raise @col.Malformed(
      "k_fold requires 2 <= n_splits <= n (got n=\{n}, n_splits=\{n_splits})",
    )
  }
  let idx = range_indices(n)
  if shuffle {
    shuffle_in_place(idx, @key.Key::new(seed))
  }
  let buckets : Array[Array[Int32]] = []
  let base = n / n_splits
  let rem = n % n_splits
  let mut cursor = 0
  for f = 0; f < n_splits; f = f + 1 {
    let sz = base + (if f < rem { 1 } else { 0 })
    let b : Array[Int32] = Array(capacity=sz)
    for j = 0; j < sz; j = j + 1 {
      b.push(idx[cursor + j])
    }
    buckets.push(b)
    cursor = cursor + sz
  }
  folds_from_buckets(buckets)
}

///|
/// Stratified K-Fold preserving class label proportions in every fold.
pub fn stratified_k_fold(
  labels : ArrayView[Int32],
  n_splits~ : Int32,
  shuffle~ : Bool = true,
  seed~ : UInt64 = 0UL,
) -> Array[FoldSplit] raise @col.Refused {
  let n = labels.length()
  if n < 2 || n_splits < 2 || n_splits > n {
    raise @col.Malformed(
      "stratified_k_fold requires 2 <= n_splits <= n (got n=\{n}, n_splits=\{n_splits})",
    )
  }
  let by_class : Map[Int32, Array[Int32]] = Map([])
  let classes : Array[Int32] = []
  for i = 0; i < n; i = i + 1 {
    let c = labels[i]
    match by_class.get(c) {
      Some(arr) => arr.push(i)
      None => {
        by_class[c] = [i]
        classes.push(c)
      }
    }
  }
  classes.sort()
  let buckets : Array[Array[Int32]] = []
  for _f = 0; _f < n_splits; _f = _f + 1 {
    buckets.push([])
  }
  let root_key = @key.Key::new(seed)
  let mut offset = 0
  for ci = 0; ci < classes.length(); ci = ci + 1 {
    let c = classes[ci]
    let arr = by_class[c]
    if shuffle {
      shuffle_in_place(arr, root_key.fold_in(c.to_uint64()))
    }
    for idx in arr {
      buckets[offset % n_splits].push(idx)
      offset = offset + 1
    }
  }
  folds_from_buckets(buckets)
}

///|
/// Repeated Stratified K-Fold with independent deterministic seeds per repeat.
pub fn repeated_stratified_k_fold(
  labels : ArrayView[Int32],
  n_splits~ : Int32,
  n_repeats~ : Int32,
  seed~ : UInt64 = 0UL,
) -> Array[FoldSplit] raise @col.Refused {
  if n_repeats < 1 {
    raise @col.Malformed("n_repeats must be >= 1, got \{n_repeats}")
  }
  let root_key = @key.Key::new(seed)
  let out : Array[FoldSplit] = []
  for r = 0; r < n_repeats; r = r + 1 {
    let rkey = root_key.fold_in(r.to_uint64())
    let folds = stratified_k_fold(labels, n_splits~, shuffle=true, seed=rkey.k0)
    for f in folds {
      out.push(f)
    }
  }
  out
}

///|
/// Group K-Fold ensuring no group appears in both train and validation of any fold.
pub fn group_k_fold(
  groups : ArrayView[Int32],
  n_splits~ : Int32,
) -> Array[FoldSplit] raise @col.Refused {
  let n = groups.length()
  let by_group : Map[Int32, Array[Int32]] = Map([])
  let gids : Array[Int32] = []
  for i = 0; i < n; i = i + 1 {
    let g = groups[i]
    match by_group.get(g) {
      Some(arr) => arr.push(i)
      None => {
        by_group[g] = [i]
        gids.push(g)
      }
    }
  }
  if n_splits < 2 || n_splits > gids.length() {
    raise @col.Malformed(
      "group_k_fold requires 2 <= n_splits <= n_groups (\{gids.length()})",
    )
  }
  // Sort groups by descending size (ties by ascending id) for balanced folds.
  gids.sort_by(fn(a, b) {
    let sa = by_group[a].length()
    let sb = by_group[b].length()
    if sa != sb {
      sb - sa
    } else {
      a - b
    }
  })
  let buckets : Array[Array[Int32]] = []
  let sizes : Array[Int32] = Array::make(n_splits, 0)
  for _f = 0; _f < n_splits; _f = _f + 1 {
    buckets.push([])
  }
  for g in gids {
    let mut best = 0
    for f = 1; f < n_splits; f = f + 1 {
      if sizes[f] < sizes[best] {
        best = f
      }
    }
    for idx in by_group[g] {
      buckets[best].push(idx)
    }
    sizes[best] = sizes[best] + by_group[g].length()
  }
  folds_from_buckets(buckets)
}

///|
/// Stratified Group K-Fold balancing both class proportions and group sizes without group leakage.
pub fn stratified_group_k_fold(
  labels : ArrayView[Int32],
  groups : ArrayView[Int32],
  n_splits~ : Int32,
  seed~ : UInt64 = 0UL,
) -> Array[FoldSplit] raise @col.Refused {
  let n = labels.length()
  if n != groups.length() {
    raise @col.ShapeMismatch("labels and groups must have identical lengths")
  }
  let by_group : Map[Int32, Array[Int32]] = Map([])
  let gids : Array[Int32] = []
  let total_class : Map[Int32, Int32] = Map([])
  for i = 0; i < n; i = i + 1 {
    let g = groups[i]
    let c = labels[i]
    total_class[c] = total_class.get(c).unwrap_or(0) + 1
    match by_group.get(g) {
      Some(arr) => arr.push(i)
      None => {
        by_group[g] = [i]
        gids.push(g)
      }
    }
  }
  if n_splits < 2 || n_splits > gids.length() {
    raise @col.Malformed(
      "stratified_group_k_fold requires 2 <= n_splits <= n_groups (\{gids.length()})",
    )
  }
  let rkey = @key.Key::new(seed)
  shuffle_in_place(gids, rkey)
  gids.sort_by(fn(a, b) { by_group[b].length() - by_group[a].length() })
  let buckets : Array[Array[Int32]] = []
  let fold_class : Array[Map[Int32, Int32]] = []
  let fold_size : Array[Int32] = Array::make(n_splits, 0)
  for _f = 0; _f < n_splits; _f = _f + 1 {
    buckets.push([])
    fold_class.push(Map([]))
  }
  for g in gids {
    let gcounts : Map[Int32, Int32] = Map([])
    for idx in by_group[g] {
      let c = labels[idx]
      gcounts[c] = gcounts.get(c).unwrap_or(0) + 1
    }
    let mut best_fold = 0
    let mut best_score = 1.0e300
    for f = 0; f < n_splits; f = f + 1 {
      let mut score = 0.0
      for c, total in total_class {
        let target = total.to_double() / n_splits.to_double()
        let cur = (fold_class[f].get(c).unwrap_or(0) +
        gcounts.get(c).unwrap_or(0)).to_double()
        let diff = cur - target
        score = score + diff * diff / (target + 1.0)
      }
      score = score + 1.0e-3 * fold_size[f].to_double()
      if score < best_score {
        best_score = score
        best_fold = f
      }
    }
    for idx in by_group[g] {
      buckets[best_fold].push(idx)
    }
    for c, cnt in gcounts {
      fold_class[best_fold][c] = fold_class[best_fold].get(c).unwrap_or(0) + cnt
    }
    fold_size[best_fold] = fold_size[best_fold] + by_group[g].length()
  }
  folds_from_buckets(buckets)
}

///|
/// Leave-one-out cross-validation splits.
pub fn leave_one_out(n : Int32) -> Array[FoldSplit] raise @col.Refused {
  if n < 2 {
    raise @col.Malformed("leave_one_out requires n >= 2, got \{n}")
  }
  let out : Array[FoldSplit] = Array(capacity=n)
  for v = 0; v < n; v = v + 1 {
    let train : Array[Int32] = Array(capacity=n - 1)
    for i = 0; i < n; i = i + 1 {
      if i != v {
        train.push(i)
      }
    }
    out.push({ train, val: [v], })
  }
  out
}

///|
/// Forward-chaining time-series split guaranteeing `max(train) + gap < min(val)`.
pub fn time_series_split(
  n : Int32,
  n_splits~ : Int32,
  gap~ : Int32 = 0,
  max_train_size? : Int32,
) -> Array[FoldSplit] raise @col.Refused {
  if n_splits < 1 || gap < 0 {
    raise @col.Malformed(
      "time_series_split requires n_splits >= 1 and gap >= 0",
    )
  }
  let n_folds = n_splits + 1
  if n_folds > n {
    raise @col.Malformed(
      "time_series_split requires n_splits + 1 <= n (got n=\{n}, n_splits=\{n_splits})",
    )
  }
  let test_size = n / n_folds
  if test_size < 1 {
    raise @col.Malformed("time_series_split test fold size is 0")
  }
  let out : Array[FoldSplit] = Array(capacity=n_splits)
  let first_test_start = n - n_splits * test_size
  for f = 0; f < n_splits; f = f + 1 {
    let val_start = first_test_start + f * test_size
    let val_end = val_start + test_size
    let train_end = val_start - gap
    if train_end <= 0 {
      raise @col.Malformed(
        "time_series_split gap=\{gap} leaves empty train set at fold \{f}",
      )
    }
    let train_start = match max_train_size {
      Some(m) => {
        if m <= 0 {
          raise @col.Malformed("max_train_size must be positive")
        }
        if train_end - m > 0 {
          train_end - m
        } else {
          0
        }
      }
      None => 0
    }
    let train : Array[Int32] = Array(capacity=train_end - train_start)
    for i = train_start; i < train_end; i = i + 1 {
      train.push(i)
    }
    let val : Array[Int32] = Array(capacity=val_end - val_start)
    for i = val_start; i < val_end; i = i + 1 {
      val.push(i)
    }
    out.push({ train, val, })
  }
  out
}

///|
/// Three-way `(train, val, test)` split supporting optional stratification or group isolation.
pub fn train_val_test_split(
  n : Int32,
  val_ratio~ : Double = 0.1,
  test_ratio~ : Double = 0.1,
  seed~ : UInt64 = 0UL,
  stratify? : ArrayView[Int32],
  groups? : ArrayView[Int32],
) -> (Array[Int32], Array[Int32], Array[Int32]) raise @col.Refused {
  if n < 3 ||
    val_ratio < 0.0 ||
    test_ratio < 0.0 ||
    val_ratio + test_ratio >= 1.0 {
    raise @col.Malformed(
      "train_val_test_split requires n >= 3 and 0 <= val_ratio + test_ratio < 1",
    )
  }
  let n_val = (n.to_double() * val_ratio + 0.5).to_int()
  let n_test = (n.to_double() * test_ratio + 0.5).to_int()
  match groups {
    Some(gs) => {
      if gs.length() != n {
        raise @col.ShapeMismatch("groups length must equal n")
      }
      let by_g : Map[Int32, Array[Int32]] = Map([])
      let gids : Array[Int32] = []
      for i = 0; i < n; i = i + 1 {
        let g = gs[i]
        match by_g.get(g) {
          Some(a) => a.push(i)
          None => {
            by_g[g] = [i]
            gids.push(g)
          }
        }
      }
      shuffle_in_place(gids, @key.Key::new(seed))
      let test_idx : Array[Int32] = []
      let val_idx : Array[Int32] = []
      let train_idx : Array[Int32] = []
      for g in gids {
        if test_idx.length() < n_test {
          for i in by_g[g] {
            test_idx.push(i)
          }
        } else if val_idx.length() < n_val {
          for i in by_g[g] {
            val_idx.push(i)
          }
        } else {
          for i in by_g[g] {
            train_idx.push(i)
          }
        }
      }
      train_idx.sort()
      val_idx.sort()
      test_idx.sort()
      return (train_idx, val_idx, test_idx)
    }
    None => ()
  }
  match stratify {
    Some(ls) => {
      if ls.length() != n {
        raise @col.ShapeMismatch("stratify length must equal n")
      }
      let by_c : Map[Int32, Array[Int32]] = Map([])
      let cids : Array[Int32] = []
      for i = 0; i < n; i = i + 1 {
        let c = ls[i]
        match by_c.get(c) {
          Some(a) => a.push(i)
          None => {
            by_c[c] = [i]
            cids.push(c)
          }
        }
      }
      cids.sort()
      let rkey = @key.Key::new(seed)
      let test_idx : Array[Int32] = []
      let val_idx : Array[Int32] = []
      let train_idx : Array[Int32] = []
      for c in cids {
        let arr = by_c[c]
        shuffle_in_place(arr, rkey.fold_in(c.to_uint64()))
        let m = arr.length()
        let ct = (m.to_double() * test_ratio + 0.5).to_int()
        let cv = (m.to_double() * val_ratio + 0.5).to_int()
        for j = 0; j < m; j = j + 1 {
          if j < ct {
            test_idx.push(arr[j])
          } else if j < ct + cv {
            val_idx.push(arr[j])
          } else {
            train_idx.push(arr[j])
          }
        }
      }
      train_idx.sort()
      val_idx.sort()
      test_idx.sort()
      return (train_idx, val_idx, test_idx)
    }
    None => ()
  }
  let idx = range_indices(n)
  shuffle_in_place(idx, @key.Key::new(seed))
  let test_idx : Array[Int32] = []
  let val_idx : Array[Int32] = []
  let train_idx : Array[Int32] = []
  for j = 0; j < n; j = j + 1 {
    if j < n_test {
      test_idx.push(idx[j])
    } else if j < n_test + n_val {
      val_idx.push(idx[j])
    } else {
      train_idx.push(idx[j])
    }
  }
  train_idx.sort()
  val_idx.sort()
  test_idx.sort()
  (train_idx, val_idx, test_idx)
}
