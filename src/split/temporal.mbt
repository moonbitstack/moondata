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
/// Rolling sliding-window temporal split with fixed `train_size`, `val_size`, `step`, and `gap`.
pub fn sliding_window_split(
  n : Int32,
  train_size~ : Int32,
  val_size~ : Int32,
  step~ : Int32 = 1,
  gap~ : Int32 = 0,
) -> Array[FoldSplit] raise @col.Refused {
  if train_size < 1 || val_size < 1 || step < 1 || gap < 0 {
    raise @col.Malformed(
      "sliding_window_split requires train_size, val_size, step >= 1 and gap >= 0",
    )
  }
  let out : Array[FoldSplit] = []
  let mut start = 0
  while start + train_size + gap + val_size <= n {
    let train : Array[Int32] = Array(capacity=train_size)
    for i = start; i < start + train_size; i = i + 1 {
      train.push(i)
    }
    let val_start = start + train_size + gap
    let val : Array[Int32] = Array(capacity=val_size)
    for i = val_start; i < val_start + val_size; i = i + 1 {
      val.push(i)
    }
    out.push({ train, val, })
    start = start + step
  }
  if out.is_empty() {
    raise @col.Malformed("sliding_window_split leaves no valid windows")
  }
  out
}

///|
/// Purged K-Fold cross-validation with symmetric `purge_gap` and post-validation `embargo_pct`
/// to prevent label overlap and temporal leakage in financial/panel datasets.
pub fn purged_k_fold(
  n : Int32,
  n_splits~ : Int32,
  purge_gap~ : Int32 = 0,
  embargo_pct~ : Double = 0.0,
) -> Array[FoldSplit] raise @col.Refused {
  if n < 2 || n_splits < 2 || n_splits > n || purge_gap < 0 || embargo_pct < 0.0 {
    raise @col.Malformed(
      "purged_k_fold requires 2 <= n_splits <= n, purge_gap >= 0, embargo_pct >= 0",
    )
  }
  let embargo = (n.to_double() * embargo_pct).to_int()
  let base = n / n_splits
  let rem = n % n_splits
  let out : Array[FoldSplit] = Array(capacity=n_splits)
  let mut val_start = 0
  for f = 0; f < n_splits; f = f + 1 {
    let sz = base + (if f < rem { 1 } else { 0 })
    let val_end = val_start + sz
    let purge_lo = if val_start - purge_gap > 0 {
      val_start - purge_gap
    } else {
      0
    }
    let embargo_hi = if val_end + purge_gap + embargo < n {
      val_end + purge_gap + embargo
    } else {
      n
    }
    let train : Array[Int32] = []
    for i = 0; i < n; i = i + 1 {
      if i < purge_lo || i >= embargo_hi {
        train.push(i)
      }
    }
    let val : Array[Int32] = Array(capacity=sz)
    for i = val_start; i < val_end; i = i + 1 {
      val.push(i)
    }
    out.push({ train, val, })
    val_start = val_end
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
