///|
fn composite_key(
  df : @col.DataFrame,
  cols : Array[String],
  row : Int32,
) -> (String, Bool) raise @col.Refused {
  let sb = StringBuilder()
  let mut has_null = false
  for i, name in cols {
    if i > 0 {
      sb.write_char('\u{001f}')
    }
    let s = df.column(name)
    if s.is_null(row) {
      has_null = true
      sb.write_string("\u{0000}N")
    } else {
      sb.write_string("V:" + s.get(row).to_display())
    }
  }
  (sb.to_string(), has_null)
}

///|
fn infer_scalar_dtype(sc : @col.Scalar) -> @col.DType {
  match sc {
    @col.I64(_) => @col.Int64
    @col.I32(_) => @col.Int32
    @col.F64(_) => @col.Float64
    @col.F32(_) => @col.Float32
    @col.Bool(_) => @col.Bool
    @col.Str(_) => @col.Str
    @col.Date(_) => @col.Date
    @col.Timestamp(_) => @col.Timestamp
    @col.Binary(_) => @col.Binary
    @col.Cat(_, _) => @col.Categorical
    @col.Vec(v) => @col.FixedList(v.length())
    @col.Null => @col.Float64
  }
}

///|
fn exec_distinct(
  df : @col.DataFrame,
  subset : Array[String]?,
) -> @col.DataFrame raise @col.Refused {
  let cols = match subset {
    Some(s) => s
    None => df.column_names()
  }
  let seen : Map[String, Bool] = Map([])
  let indices : Array[Int32] = []
  for r in 0..<df.height() {
    let (key, _) = composite_key(df, cols, r)
    if !seen.contains(key) {
      seen[key] = true
      indices.push(r)
    }
  }
  df.take(indices)
}

///|
fn exec_drop_nulls(
  df : @col.DataFrame,
  subset : Array[String]?,
) -> @col.DataFrame raise @col.Refused {
  let cols = match subset {
    Some(s) => s
    None => df.column_names()
  }
  let check_series : Array[@col.Series] = []
  for name in cols {
    check_series.push(df.column(name))
  }
  let indices : Array[Int32] = []
  for r in 0..<df.height() {
    let mut ok = true
    for s in check_series {
      if s.is_null(r) {
        ok = false
        break
      }
    }
    if ok {
      indices.push(r)
    }
  }
  df.take(indices)
}

///|
fn exec_group_by(
  df : @col.DataFrame,
  keys : Array[String],
  aggs : Array[@expr.Expr],
) -> @col.DataFrame raise @col.Refused {
  if keys.is_empty() {
    let out_cols : Array[@col.Series] = []
    for agg in aggs {
      let s = eval_agg(df, agg)
      out_cols.push(
        @col.Series::from_scalars(
          @expr.output_name(agg),
          infer_scalar_dtype(s),
          [s],
        ),
      )
    }
    return @col.DataFrame::new(out_cols)
  }
  for k in keys {
    ignore(df.column(k))
  }
  let groups : Map[String, Array[Int32]] = Map([])
  let order : Array[String] = []
  for r in 0..<df.height() {
    let (key, _) = composite_key(df, keys, r)
    match groups.get(key) {
      Some(rows) => rows.push(r)
      None => {
        groups[key] = [r]
        order.push(key)
      }
    }
  }
  let key_scalars : Array[Array[@col.Scalar]] = keys.map(fn(_) { [] })
  let agg_scalars : Array[Array[@col.Scalar]] = aggs.map(fn(_) { [] })
  for key in order {
    let rows = groups.get(key).unwrap()
    let sub_df = df.take(rows)
    let first_row = rows[0]
    for ki, kname in keys {
      key_scalars[ki].push(df.column(kname).get(first_row))
    }
    for ai, agg in aggs {
      agg_scalars[ai].push(eval_agg(sub_df, agg))
    }
  }
  let out_cols : Array[@col.Series] = []
  for ki, kname in keys {
    let dt = df.column(kname).dtype()
    out_cols.push(@col.Series::from_scalars(kname, dt, key_scalars[ki]))
  }
  for ai, agg in aggs {
    let mut dt = @col.Float64
    for sc in agg_scalars[ai] {
      if sc != @col.Null {
        dt = infer_scalar_dtype(sc)
        break
      }
    }
    out_cols.push(
      @col.Series::from_scalars(@expr.output_name(agg), dt, agg_scalars[ai]),
    )
  }
  @col.DataFrame::new(out_cols)
}

///|
fn exec_group_by_dask(
  df : @col.DataFrame,
  keys : Array[String],
  aggs : Array[@expr.Expr],
  executor : DaskExecutor,
) -> @col.DataFrame raise @col.Refused {
  if df.height() <= executor.chunk_size || keys.is_empty() {
    return exec_group_by(df, keys, aggs)
  }
  for k in keys {
    ignore(df.column(k))
  }
  let groups : Map[String, Array[Int32]] = Map([])
  let order : Array[String] = []
  for r in 0..<df.height() {
    let (key, _) = composite_key(df, keys, r)
    match groups.get(key) {
      Some(rows) => rows.push(r)
      None => {
        groups[key] = [r]
        order.push(key)
      }
    }
  }
  let sub_frames : Array[@col.DataFrame] = Array(capacity=order.length())
  for key in order {
    sub_frames.push(df.take(groups.get(key).unwrap()))
  }
  let parts = BlockExecutor::run_blocks(executor, sub_frames, sub => {
    exec_group_by(sub, keys, aggs)
  })
  vstack_all(parts)
}
