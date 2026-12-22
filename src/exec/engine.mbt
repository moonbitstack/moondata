///|
/// Pluggable block execution strategy (sequential by default; can be backed by
/// distributed/parallel executors such as `@moondask`).
pub(open) trait BlockExecutor {
  fn run_blocks(
    Self,
    blocks : Array[@col.DataFrame],
    op : (@col.DataFrame) -> @col.DataFrame raise @col.Refused,
  ) -> Array[@col.DataFrame] raise @col.Refused
}

///|
pub struct SequentialExecutor {}

///|
pub fn SequentialExecutor::new() -> SequentialExecutor {
  SequentialExecutor::{ }
}

///|
pub impl BlockExecutor for SequentialExecutor with fn run_blocks(
  _self,
  blocks : Array[@col.DataFrame],
  op : (@col.DataFrame) -> @col.DataFrame raise @col.Refused,
) -> Array[@col.DataFrame] raise @col.Refused {
  let out : Array[@col.DataFrame] = []
  for b in blocks {
    out.push(op(b))
  }
  out
}

///|
/// Morsel-driven parallel block executor backed by `@moondask/tbb`.
pub struct DaskExecutor {
  chunk_size : Int32
  threads : Int32
}

///|
pub fn DaskExecutor::new(
  chunk_size~ : Int32 = 4096,
  threads~ : Int32 = 4,
) -> DaskExecutor {
  {
    chunk_size: if chunk_size < 1 {
      1
    } else {
      chunk_size
    },
    threads: if threads < 1 {
      1
    } else {
      threads
    },
  }
}

///|
pub impl BlockExecutor for DaskExecutor with fn run_blocks(
  self,
  blocks : Array[@col.DataFrame],
  op : (@col.DataFrame) -> @col.DataFrame raise @col.Refused,
) -> Array[@col.DataFrame] raise @col.Refused {
  let n = blocks.length()
  if n == 0 {
    return []
  }
  let slots : Array[@col.DataFrame?] = Array::make(n, None)
  let errs : Array[@col.Refused?] = Array::make(n, None)
  let grain = {
    let g = (n + self.threads - 1) / self.threads
    if g < 1 {
      1
    } else {
      g
    }
  }
  @tbb.parallel_for(0, n, grain~, fn(lo, hi) {
    for i = lo; i < hi; i = i + 1 {
      try {
        slots[i] = Some(op(blocks[i]))
      } catch {
        err => errs[i] = Some(err)
      }
    }
  })
  let out : Array[@col.DataFrame] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    match errs[i] {
      Some(err) => raise err
      None => ()
    }
    match slots[i] {
      Some(df) => out.push(df)
      None => raise @col.Broken("dask executor slot missing at block \{i}")
    }
  }
  out
}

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
      // Nulls always sort last regardless of Asc/Desc.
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
      let dt = match s {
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
      out_cols.push(@col.Series::from_scalars(@expr.output_name(agg), dt, [s]))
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
      match sc {
        @col.Null => ()
        @col.I64(_) => {
          dt = @col.Int64
          break
        }
        @col.F64(_) => {
          dt = @col.Float64
          break
        }
        @col.Bool(_) => {
          dt = @col.Bool
          break
        }
        @col.Str(_) => {
          dt = @col.Str
          break
        }
        @col.Date(_) => {
          dt = @col.Date
          break
        }
        @col.Timestamp(_) => {
          dt = @col.Timestamp
          break
        }
        @col.Binary(_) => {
          dt = @col.Binary
          break
        }
        @col.I32(_) => {
          dt = @col.Int32
          break
        }
        @col.F32(_) => {
          dt = @col.Float32
          break
        }
        @col.Cat(_, _) => {
          dt = @col.Categorical
          break
        }
        @col.Vec(v) => {
          dt = @col.FixedList(v.length())
          break
        }
      }
    }
    out_cols.push(
      @col.Series::from_scalars(@expr.output_name(agg), dt, agg_scalars[ai]),
    )
  }
  @col.DataFrame::new(out_cols)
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

///|
/// Execute a logical plan (optimizing first by default).
pub fn collect_plan(
  plan : @expr.LogicalPlan,
  optimize~ : Bool = true,
) -> @col.DataFrame raise @col.Refused {
  let target = if optimize { @expr.optimize(plan) } else { plan }
  match target {
    Scan(df~, projection~) =>
      match projection {
        Some(cols) => df.select_cols(cols)
        None => df
      }
    Filter(input~, predicate~) =>
      exec_filter(collect_plan(input, optimize=false), predicate)
    Project(input~, exprs~) =>
      exec_project(collect_plan(input, optimize=false), exprs)
    WithColumns(input~, exprs~) =>
      exec_with_columns(collect_plan(input, optimize=false), exprs)
    Sort(input~, keys~) => exec_sort(collect_plan(input, optimize=false), keys)
    Limit(input~, count~) => collect_plan(input, optimize=false).head(count)
    Distinct(input~, subset~) =>
      exec_distinct(collect_plan(input, optimize=false), subset)
    DropNulls(input~, subset~) =>
      exec_drop_nulls(collect_plan(input, optimize=false), subset)
    GroupBy(input~, keys~, aggs~) =>
      exec_group_by(collect_plan(input, optimize=false), keys, aggs)
    Join(left~, right~, left_on~, right_on~, how~, suffix~) =>
      exec_join(
        collect_plan(left, optimize=false),
        collect_plan(right, optimize=false),
        left_on,
        right_on,
        how,
        suffix,
      )
    JoinAsof(
      left~,
      right~,
      left_on~,
      right_on~,
      by~,
      strategy~,
      tolerance~,
      suffix~,
    ) =>
      exec_join_asof(
        collect_plan(left, optimize=false),
        collect_plan(right, optimize=false),
        left_on,
        right_on,
        by,
        strategy,
        tolerance,
        suffix,
      )
    PivotWider(input~, index~, columns~, values~, agg~) =>
      exec_pivot_wider(
        collect_plan(input, optimize=false),
        index,
        columns,
        values,
        agg,
      )
    PivotLonger(input~, id_cols~, value_cols~, var_name~, val_name~) =>
      exec_pivot_longer(
        collect_plan(input, optimize=false),
        id_cols,
        value_cols,
        var_name,
        val_name,
      )
  }
}

///|
/// Materialize a `LazyFrame` into a `DataFrame`.
pub fn collect(
  lf : @expr.LazyFrame,
  optimize~ : Bool = true,
) -> @col.DataFrame raise @col.Refused {
  collect_plan(lf.plan(), optimize~)
}

///|
fn split_blocks(
  df : @col.DataFrame,
  chunk_size : Int32,
) -> Array[@col.DataFrame] {
  let cs = if chunk_size < 1 { 1 } else { chunk_size }
  let blocks : Array[@col.DataFrame] = []
  let mut off = 0
  while off < df.height() {
    blocks.push(df.slice(off, cs))
    off = off + cs
  }
  blocks
}

///|
fn collect_chunked_plan(
  plan : @expr.LogicalPlan,
  chunk_size : Int32,
  executor : &BlockExecutor,
) -> @col.DataFrame raise @col.Refused {
  match plan {
    Filter(input=Scan(df~, projection~), predicate~) => {
      let base = match projection {
        Some(cols) => df.select_cols(cols)
        None => df
      }
      let blocks = split_blocks(base, chunk_size)
      let out = executor.run_blocks(blocks, b => exec_filter(b, predicate))
      let mut acc = @col.DataFrame::empty()
      for b in out {
        acc = acc.vstack(b)
      }
      acc
    }
    Project(input=Scan(df~, projection~), exprs~) => {
      let base = match projection {
        Some(cols) => df.select_cols(cols)
        None => df
      }
      let blocks = split_blocks(base, chunk_size)
      let out = executor.run_blocks(blocks, b => exec_project(b, exprs))
      let mut acc = @col.DataFrame::empty()
      for b in out {
        acc = acc.vstack(b)
      }
      acc
    }
    _ => collect_plan(plan, optimize=false)
  }
}

///|
/// Execute a `LazyFrame` in row chunks via `BlockExecutor`.
pub fn collect_chunked(
  lf : @expr.LazyFrame,
  chunk_size~ : Int32,
  executor~ : &BlockExecutor = SequentialExecutor::new(),
) -> @col.DataFrame raise @col.Refused {
  let opt = @expr.optimize(lf.plan())
  collect_chunked_plan(opt, chunk_size, executor)
}

///|
fn vstack_all(
  blocks : Array[@col.DataFrame],
) -> @col.DataFrame raise @col.Refused {
  let mut acc = @col.DataFrame::empty()
  for b in blocks {
    acc = acc.vstack(b)
  }
  acc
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
  // Partition rows preserving first-seen key order, then aggregate each group in parallel.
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

///|
fn collect_dask_plan(
  plan : @expr.LogicalPlan,
  executor : DaskExecutor,
) -> @col.DataFrame raise @col.Refused {
  match plan {
    Scan(df~, projection~) =>
      match projection {
        Some(cols) => df.select_cols(cols)
        None => df
      }
    Filter(input~, predicate~) => {
      let base = collect_dask_plan(input, executor)
      if base.height() == 0 {
        return base
      }
      let blocks = split_blocks(base, executor.chunk_size)
      vstack_all(
        BlockExecutor::run_blocks(executor, blocks, b => {
          exec_filter(b, predicate)
        }),
      )
    }
    Project(input~, exprs~) => {
      let base = collect_dask_plan(input, executor)
      if base.height() == 0 {
        return exec_project(base, exprs)
      }
      let blocks = split_blocks(base, executor.chunk_size)
      vstack_all(
        BlockExecutor::run_blocks(executor, blocks, b => exec_project(b, exprs)),
      )
    }
    WithColumns(input~, exprs~) => {
      let base = collect_dask_plan(input, executor)
      if base.height() == 0 {
        return exec_with_columns(base, exprs)
      }
      let has_window = exprs.any(fn(e) {
        match e {
          @expr.RollingMean(_, _)
          | @expr.RollingSum(_, _)
          | @expr.Shift(_, _)
          | @expr.Rank(_)
          | @expr.Over(_, _)
          | @expr.Agg(_, _) => true
          _ => false
        }
      })
      if has_window {
        exec_with_columns(base, exprs)
      } else {
        let blocks = split_blocks(base, executor.chunk_size)
        vstack_all(
          BlockExecutor::run_blocks(executor, blocks, b => {
            exec_with_columns(b, exprs)
          }),
        )
      }
    }
    GroupBy(input~, keys~, aggs~) =>
      exec_group_by_dask(
        collect_dask_plan(input, executor),
        keys,
        aggs,
        executor,
      )
    Join(left~, right~, left_on~, right_on~, how~, suffix~) =>
      exec_join(
        collect_dask_plan(left, executor),
        collect_dask_plan(right, executor),
        left_on,
        right_on,
        how,
        suffix,
      )
    JoinAsof(
      left~,
      right~,
      left_on~,
      right_on~,
      by~,
      strategy~,
      tolerance~,
      suffix~,
    ) =>
      exec_join_asof(
        collect_dask_plan(left, executor),
        collect_dask_plan(right, executor),
        left_on,
        right_on,
        by,
        strategy,
        tolerance,
        suffix,
      )
    Sort(input~, keys~) => exec_sort(collect_dask_plan(input, executor), keys)
    Limit(input~, count~) => collect_dask_plan(input, executor).head(count)
    Distinct(input~, subset~) =>
      exec_distinct(collect_dask_plan(input, executor), subset)
    DropNulls(input~, subset~) =>
      exec_drop_nulls(collect_dask_plan(input, executor), subset)
    PivotWider(input~, index~, columns~, values~, agg~) =>
      exec_pivot_wider(
        collect_dask_plan(input, executor),
        index,
        columns,
        values,
        agg,
      )
    PivotLonger(input~, id_cols~, value_cols~, var_name~, val_name~) =>
      exec_pivot_longer(
        collect_dask_plan(input, executor),
        id_cols,
        value_cols,
        var_name,
        val_name,
      )
  }
}

///|
/// Execute a `LazyFrame` in parallel morsels via `DaskExecutor`.
pub fn collect_dask(
  lf : @expr.LazyFrame,
  chunk_size~ : Int32 = 4096,
  threads~ : Int32 = 4,
  optimize~ : Bool = true,
) -> @col.DataFrame raise @col.Refused {
  let target = if optimize { @expr.optimize(lf.plan()) } else { lf.plan() }
  collect_dask_plan(target, DaskExecutor::new(chunk_size~, threads~))
}
