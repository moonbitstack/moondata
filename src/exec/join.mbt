///|
fn exec_cross_join(
  left : @col.DataFrame,
  right : @col.DataFrame,
  suffix : String,
) -> @col.DataFrame raise @col.Refused {
  let nl = left.height()
  let nr = right.height()
  let left_rows : Array[Int32] = Array(capacity=nl * nr)
  let right_rows : Array[Int32] = Array(capacity=nl * nr)
  for l = 0; l < nl; l = l + 1 {
    for r = 0; r < nr; r = r + 1 {
      left_rows.push(l)
      right_rows.push(r)
    }
  }
  let left_name_set : Map[String, Bool] = Map([])
  for name in left.column_names() {
    left_name_set[name] = true
  }
  let taken_left = left.take(left_rows)
  let taken_right = right.take(right_rows)
  let out_cols : Array[@col.Series] = []
  for s in taken_left.columns() {
    out_cols.push(s)
  }
  for s in taken_right.columns() {
    let out_name = if left_name_set.contains(s.name()) {
      s.name() + suffix
    } else {
      s.name()
    }
    out_cols.push(s.rename(out_name))
  }
  @col.DataFrame::new(out_cols)
}

///|
fn asof_key_i64(sc : @col.Scalar) -> Int64? {
  match sc {
    @col.Null => None
    @col.I64(v) => Some(v)
    @col.I32(v) => Some(v.to_int64())
    @col.Date(d) => Some(d.to_int64())
    @col.Timestamp(t) => Some(t)
    @col.F64(f) => Some(f.to_int64())
    @col.F32(f) => Some(f.to_double().to_int64())
    _ => None
  }
}

///|
fn abs_diff_i64(a : Int64, b : Int64) -> Int64 {
  if a >= b {
    a - b
  } else {
    b - a
  }
}

///|
fn find_asof_match(
  target : Int64,
  sorted : Array[(Int64, Int32)],
  strategy : @expr.AsofStrategy,
  tolerance : Int64?,
) -> Int32 {
  let n = sorted.length()
  if n == 0 {
    return -1
  }
  // Upper bound: first index where sorted[i].0 > target.
  let mut lo = 0
  let mut hi = n
  while lo < hi {
    let mid = lo + (hi - lo) / 2
    if sorted[mid].0 <= target {
      lo = mid + 1
    } else {
      hi = mid
    }
  }
  let chosen = match strategy {
    Backward => if lo > 0 { lo - 1 } else { -1 }
    Forward =>
      if lo > 0 && sorted[lo - 1].0 == target {
        lo - 1
      } else if lo < n {
        lo
      } else {
        -1
      }
    Nearest => {
      let has_left = lo > 0
      let has_right = lo < n
      if has_left && has_right {
        let dl = abs_diff_i64(target, sorted[lo - 1].0)
        let dr = abs_diff_i64(sorted[lo].0, target)
        if dl <= dr {
          lo - 1
        } else {
          lo
        }
      } else if has_left {
        lo - 1
      } else if has_right {
        lo
      } else {
        -1
      }
    }
  }
  if chosen < 0 {
    return -1
  }
  let (rk, row_idx) = sorted[chosen]
  match tolerance {
    Some(tol) => if abs_diff_i64(target, rk) <= tol { row_idx } else { -1 }
    None => row_idx
  }
}

///|
/// Execute a temporal nearest-key `join_asof` between `left` and `right`.
fn exec_join_asof(
  left : @col.DataFrame,
  right : @col.DataFrame,
  left_on : String,
  right_on : String,
  by : Array[String],
  strategy : @expr.AsofStrategy,
  tolerance : Int64?,
  suffix : String,
) -> @col.DataFrame raise @col.Refused {
  let lk_s = left.column(left_on)
  let rk_s = right.column(right_on)
  for c in by {
    ignore(left.column(c))
    ignore(right.column(c))
  }
  match tolerance {
    Some(tol) =>
      if tol < 0L {
        raise @col.Malformed("join_asof tolerance must be non-negative")
      }
    None => ()
  }
  let groups : Map[String, Array[(Int64, Int32)]] = Map([])
  for r in 0..<right.height() {
    match asof_key_i64(rk_s.get(r)) {
      None => continue
      Some(kv) => {
        let (gk, has_null) = if by.is_empty() {
          ("", false)
        } else {
          composite_key(right, by, r)
        }
        if has_null {
          continue
        }
        match groups.get(gk) {
          Some(arr) => arr.push((kv, r))
          None => groups[gk] = [(kv, r)]
        }
      }
    }
  }
  for _, arr in groups {
    arr.sort_by(fn(a, b) {
      if a.0 < b.0 {
        -1
      } else if a.0 > b.0 {
        1
      } else {
        a.1 - b.1
      }
    })
  }
  let nl = left.height()
  let left_rows : Array[Int32] = Array(capacity=nl)
  let right_rows : Array[Int32] = Array(capacity=nl)
  for l in 0..<nl {
    left_rows.push(l)
    match asof_key_i64(lk_s.get(l)) {
      None => right_rows.push(-1)
      Some(lv) => {
        let (gk, has_null) = if by.is_empty() {
          ("", false)
        } else {
          composite_key(left, by, l)
        }
        if has_null {
          right_rows.push(-1)
        } else {
          match groups.get(gk) {
            Some(sorted) =>
              right_rows.push(find_asof_match(lv, sorted, strategy, tolerance))
            None => right_rows.push(-1)
          }
        }
      }
    }
  }
  let by_set : Map[String, Bool] = Map([])
  for c in by {
    by_set[c] = true
  }
  let left_name_set : Map[String, Bool] = Map([])
  for name in left.column_names() {
    left_name_set[name] = true
  }
  let taken_left = left.take(left_rows)
  let taken_right = right.take(right_rows)
  let out_cols : Array[@col.Series] = []
  for s in taken_left.columns() {
    out_cols.push(s)
  }
  for s in taken_right.columns() {
    if by_set.contains(s.name()) {
      continue
    }
    let out_name = if left_name_set.contains(s.name()) {
      s.name() + suffix
    } else {
      s.name()
    }
    out_cols.push(s.rename(out_name))
  }
  @col.DataFrame::new(out_cols)
}
