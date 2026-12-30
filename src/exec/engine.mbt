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
/// Single-threaded in-order block executor.
pub struct SequentialExecutor {}

///|
/// Create a new `SequentialExecutor`.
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
/// Create a new `DaskExecutor` with morsel `chunk_size` and target worker `threads`.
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
      vstack_all(executor.run_blocks(blocks, b => exec_filter(b, predicate)))
    }
    Project(input=Scan(df~, projection~), exprs~) => {
      let base = match projection {
        Some(cols) => df.select_cols(cols)
        None => df
      }
      let blocks = split_blocks(base, chunk_size)
      vstack_all(executor.run_blocks(blocks, b => exec_project(b, exprs)))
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
  collect_chunked_plan(@expr.optimize(lf.plan()), chunk_size, executor)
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
