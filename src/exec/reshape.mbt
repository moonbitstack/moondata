///|
fn exec_filter(
  df : @col.DataFrame,
  pred : @expr.Expr,
) -> @col.DataFrame raise @col.Refused {
  let mask_s = eval_expr(df, pred)
  let mask : Array[Bool] = []
  for i in 0..<df.height() {
    mask.push(mask_s.get(i).as_bool().unwrap_or(false))
  }
  df.filter_mask(mask)
}

///|
fn exec_project(
  df : @col.DataFrame,
  exprs : Array[@expr.Expr],
) -> @col.DataFrame raise @col.Refused {
  let cols : Array[@col.Series] = []
  for e in exprs {
    cols.push(eval_expr(df, e))
  }
  @col.DataFrame::new(cols)
}

///|
fn exec_with_columns(
  df : @col.DataFrame,
  exprs : Array[@expr.Expr],
) -> @col.DataFrame raise @col.Refused {
  let mut cur = df
  for e in exprs {
    cur = cur.with_column(eval_expr(cur, e))
  }
  cur
}

///|
fn exec_sort(
  df : @col.DataFrame,
  keys : Array[@expr.SortKey],
) -> @col.DataFrame raise @col.Refused {
  if keys.is_empty() || df.height() <= 1 {
    return df
  }
  let key_series : Array[(@col.Series, Bool)] = []
  for k in keys {
    key_series.push((df.column(k.column), k.descending))
  }
  let indices : Array[Int32] = []
  for i in 0..<df.height() {
    indices.push(i)
  }
  indices.sort_by(fn(a, b) {
    for ks in key_series {
      let (s, desc) = ks
      let va = s.get(a)
      let vb = s.get(b)
      match (va, vb) {
        (@col.Null, @col.Null) => continue
        (@col.Null, _) => return 1
        (_, @col.Null) => return -1
        _ => ()
      }
      let cmp = va.compare(vb)
      if cmp != 0 {
        return if desc { -cmp } else { cmp }
      }
    }
    a - b
  })
  df.take(indices)
}

///|
fn exec_join(
  left : @col.DataFrame,
  right : @col.DataFrame,
  left_on : Array[String],
  right_on : Array[String],
  how : @expr.JoinHow,
  suffix : String,
) -> @col.DataFrame raise @col.Refused {
  if how == Cross {
    return exec_cross_join(left, right, suffix)
  }
  if left_on.length() != right_on.length() || left_on.is_empty() {
    raise @col.ShapeMismatch(
      "join key column counts must match and be non-empty",
    )
  }
  for k in left_on {
    ignore(left.column(k))
  }
  for k in right_on {
    ignore(right.column(k))
  }
  let right_map : Map[String, Array[Int32]] = Map([])
  for r in 0..<right.height() {
    let (key, has_null) = composite_key(right, right_on, r)
    if has_null {
      continue
    }
    match right_map.get(key) {
      Some(arr) => arr.push(r)
      None => right_map[key] = [r]
    }
  }

  let left_rows : Array[Int32] = []
  let right_rows : Array[Int32] = []
  let right_matched : Array[Bool] = Array::make(right.height(), false)

  for l in 0..<left.height() {
    let (key, has_null) = composite_key(left, left_on, l)
    let matches = if has_null { None } else { right_map.get(key) }
    match how {
      Semi =>
        match matches {
          Some(arr) => if !arr.is_empty() { left_rows.push(l) }
          None => ()
        }
      Anti =>
        match matches {
          Some(arr) => if arr.is_empty() { left_rows.push(l) }
          None => left_rows.push(l)
        }
      Inner =>
        match matches {
          Some(arr) =>
            for r in arr {
              left_rows.push(l)
              right_rows.push(r)
            }
          None => ()
        }
      Left | Full =>
        match matches {
          Some(arr) =>
            for r in arr {
              left_rows.push(l)
              right_rows.push(r)
              right_matched[r] = true
            }
          None => {
            left_rows.push(l)
            right_rows.push(-1)
          }
        }
      Right =>
        match matches {
          Some(arr) =>
            for r in arr {
              left_rows.push(l)
              right_rows.push(r)
              right_matched[r] = true
            }
          None => ()
        }
      Cross => ()
    }
  }

  if how == Semi || how == Anti {
    return left.take(left_rows)
  }
  if how == Right || how == Full {
    for r in 0..<right.height() {
      if !right_matched[r] {
        left_rows.push(-1)
        right_rows.push(r)
      }
    }
  }

  let right_key_set : Map[String, Bool] = Map([])
  for k in right_on {
    right_key_set[k] = true
  }
  let left_name_set : Map[String, Bool] = Map([])
  for name in left.column_names() {
    left_name_set[name] = true
  }

  let out_cols : Array[@col.Series] = []
  let taken_left = left.take(left_rows)
  let taken_right = right.take(right_rows)
  for s in taken_left.columns() {
    out_cols.push(s)
  }
  for s in taken_right.columns() {
    if right_key_set.contains(s.name()) {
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

///|
fn exec_pivot_wider(
  df : @col.DataFrame,
  index : Array[String],
  columns : String,
  values : String,
  agg : @expr.AggOp,
) -> @col.DataFrame raise @col.Refused {
  let col_s = df.column(columns)
  let val_s = df.column(values)
  let pivot_vals : Array[String] = []
  let pivot_seen : Map[String, Bool] = Map([])
  for r in 0..<df.height() {
    if !col_s.is_null(r) {
      let pv = col_s.get(r).to_display()
      if !pivot_seen.contains(pv) {
        pivot_seen[pv] = true
        pivot_vals.push(pv)
      }
    }
  }
  let groups : Map[String, Array[Int32]] = Map([])
  let group_order : Array[String] = []
  for r in 0..<df.height() {
    let (gk, _) = composite_key(df, index, r)
    match groups.get(gk) {
      Some(arr) => arr.push(r)
      None => {
        groups[gk] = [r]
        group_order.push(gk)
      }
    }
  }
  let idx_scalars : Array[Array[@col.Scalar]] = index.map(fn(_) { [] })
  let piv_scalars : Array[Array[@col.Scalar]] = pivot_vals.map(fn(_) { [] })
  for gk in group_order {
    let rows = groups.get(gk).unwrap()
    let first = rows[0]
    for ki, kname in index {
      idx_scalars[ki].push(df.column(kname).get(first))
    }
    for pi, pv in pivot_vals {
      let bucket : Array[@col.Scalar] = []
      for r in rows {
        if !col_s.is_null(r) && col_s.get(r).to_display() == pv {
          bucket.push(val_s.get(r))
        }
      }
      if bucket.is_empty() {
        piv_scalars[pi].push(@col.Null)
      } else {
        let tmp_s = @col.Series::from_scalars(values, val_s.dtype(), bucket)
        let tmp_df = @col.DataFrame::new([tmp_s])
        piv_scalars[pi].push(
          eval_agg(tmp_df, @expr.Agg(agg, @expr.Col(values))),
        )
      }
    }
  }
  let out_cols : Array[@col.Series] = []
  for ki, kname in index {
    out_cols.push(
      @col.Series::from_scalars(
        kname,
        df.column(kname).dtype(),
        idx_scalars[ki],
      ),
    )
  }
  for pi, pv in pivot_vals {
    out_cols.push(@col.Series::from_scalars(pv, val_s.dtype(), piv_scalars[pi]))
  }
  @col.DataFrame::new(out_cols)
}

///|
fn exec_pivot_longer(
  df : @col.DataFrame,
  id_cols : Array[String],
  value_cols : Array[String],
  var_name : String,
  val_name : String,
) -> @col.DataFrame raise @col.Refused {
  for c in id_cols {
    ignore(df.column(c))
  }
  for c in value_cols {
    ignore(df.column(c))
  }
  let id_scalars : Array[Array[@col.Scalar]] = id_cols.map(fn(_) { [] })
  let var_vals : Array[String] = []
  let val_scalars : Array[@col.Scalar] = []
  let mut val_dtype = if value_cols.is_empty() {
    @col.DType::Str
  } else {
    df.column(value_cols[0]).dtype()
  }
  for vc in value_cols {
    if df.column(vc).dtype() != val_dtype {
      val_dtype = @col.Float64
    }
  }
  for r in 0..<df.height() {
    for vc in value_cols {
      for ki, kname in id_cols {
        id_scalars[ki].push(df.column(kname).get(r))
      }
      var_vals.push(vc)
      val_scalars.push(df.column(vc).get(r))
    }
  }
  let out_cols : Array[@col.Series] = []
  for ki, kname in id_cols {
    out_cols.push(
      @col.Series::from_scalars(kname, df.column(kname).dtype(), id_scalars[ki]),
    )
  }
  out_cols.push(@col.Series::from_str(var_name, var_vals))
  out_cols.push(@col.Series::from_scalars(val_name, val_dtype, val_scalars))
  @col.DataFrame::new(out_cols)
}
