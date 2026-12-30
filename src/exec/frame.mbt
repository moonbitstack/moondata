///|
fn in_window_interval(
  ts : Int64,
  lo : Int64,
  hi : Int64,
  closed : @expr.ClosedSide,
) -> Bool {
  match closed {
    Left => ts >= lo && ts < hi
    Right => ts > lo && ts <= hi
    Both => ts >= lo && ts <= hi
    Neither => ts > lo && ts < hi
  }
}

///|
/// Dynamic temporal window aggregation over an irregular timestamp column (`Polars` `group_by_dynamic`).
pub fn group_by_dynamic(
  df : @col.DataFrame,
  index_col : String,
  every_ms~ : Int64,
  period_ms? : Int64,
  offset_ms~ : Int64 = 0L,
  closed~ : @expr.ClosedSide = Left,
  aggs~ : Array[@expr.Expr],
) -> @col.DataFrame raise @col.Refused {
  if every_ms <= 0L {
    raise @col.Malformed("group_by_dynamic requires every_ms > 0")
  }
  let period = match period_ms {
    Some(p) =>
      if p <= 0L {
        raise @col.Malformed("group_by_dynamic requires period_ms > 0")
      } else {
        p
      }
    None => every_ms
  }
  let idx_s = df.column(index_col)
  let n = df.height()
  if n == 0 {
    return @col.DataFrame::empty()
  }
  let ts_vals : Array[Int64] = Array(capacity=n)
  let mut min_t = 0L
  let mut max_t = 0L
  let mut first = true
  for i = 0; i < n; i = i + 1 {
    let t = match idx_s.get(i).as_i64() {
      Some(v) => v
      None => raise @col.TypeMismatch("index_col must be numeric/timestamp")
    }
    ts_vals.push(t)
    if first || t < min_t {
      min_t = t
      first = false
    }
    if t > max_t {
      max_t = t
    }
  }
  let start = floor_div_i64(min_t - offset_ms, every_ms) * every_ms + offset_ms
  let win_starts : Array[@col.Scalar] = []
  let agg_cols : Array[Array[@col.Scalar]] = aggs.map(fn(_) { [] })
  let mut w = start
  while w <= max_t {
    let hi = w + period
    let rows : Array[Int32] = []
    for i = 0; i < n; i = i + 1 {
      if in_window_interval(ts_vals[i], w, hi, closed) {
        rows.push(i)
      }
    }
    if !rows.is_empty() {
      let sub = df.take(rows)
      win_starts.push(
        if idx_s.dtype() == @col.Timestamp {
          @col.Timestamp(w)
        } else {
          @col.I64(w)
        },
      )
      for ai, agg in aggs {
        agg_cols[ai].push(eval_agg(sub, agg))
      }
    }
    w = w + every_ms
  }
  let out : Array[@col.Series] = [
    @col.Series::from_scalars(index_col, idx_s.dtype(), win_starts),
  ]
  for ai, agg in aggs {
    let mut dt = @col.Float64
    for sc in agg_cols[ai] {
      if sc != @col.Null {
        dt = infer_scalar_dtype(sc)
        break
      }
    }
    out.push(
      @col.Series::from_scalars(@expr.output_name(agg), dt, agg_cols[ai]),
    )
  }
  @col.DataFrame::new(out)
}

///|
/// Exponentially weighted moving mean over a numeric `Series`.
pub fn ewm_mean(
  s : @col.Series,
  alpha~ : Double,
) -> @col.Series raise @col.Refused {
  if alpha <= 0.0 || alpha > 1.0 || alpha.is_nan() {
    raise @col.Malformed("ewm_mean requires 0 < alpha <= 1")
  }
  let out : Array[Double?] = []
  let mut state : Double? = None
  for i = 0; i < s.len(); i = i + 1 {
    match s.get(i).as_f64() {
      None => out.push(state)
      Some(x) => {
        let next = match state {
          None => x
          Some(prev) => alpha * x + (1.0 - alpha) * prev
        }
        state = Some(next)
        out.push(Some(next))
      }
    }
  }
  @col.Series::from_f64_opt(s.name(), out)
}

///|
/// Compute an aggregate over an explicit `WindowFrame` (`RowsBetween` or `RangeBetween`).
pub fn eval_window_frame(
  s : @col.Series,
  order_col : @col.Series,
  frame : @expr.WindowFrame,
  op : @expr.AggOp,
) -> @col.Series raise @col.Refused {
  let n = s.len()
  if order_col.len() != n {
    raise @col.ShapeMismatch("order_col length must match series length")
  }
  let out : Array[@col.Scalar] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    let idxs : Array[Int32] = []
    match frame {
      RowsBetween(lo_b, hi_b) => {
        let lo = match lo_b {
          UnboundedPreceding => 0
          Preceding(k) => {
            let v = i - k.to_int()
            if v < 0 {
              0
            } else {
              v
            }
          }
          CurrentRow => i
          Following(k) => {
            let v = i + k.to_int()
            if v >= n {
              n - 1
            } else {
              v
            }
          }
          UnboundedFollowing => n - 1
        }
        let hi = match hi_b {
          UnboundedPreceding => 0
          Preceding(k) => {
            let v = i - k.to_int()
            if v < 0 {
              -1
            } else {
              v
            }
          }
          CurrentRow => i
          Following(k) => {
            let v = i + k.to_int()
            if v >= n {
              n - 1
            } else {
              v
            }
          }
          UnboundedFollowing => n - 1
        }
        for j = lo; j <= hi; j = j + 1 {
          if j >= 0 && j < n {
            idxs.push(j)
          }
        }
      }
      RangeBetween(lo_b, hi_b) =>
        match order_col.get(i).as_i64() {
          None => ()
          Some(cur) =>
            for j = 0; j < n; j = j + 1 {
              match order_col.get(j).as_i64() {
                None => ()
                Some(v) => {
                  let ok_lo = match lo_b {
                    UnboundedPreceding => true
                    Preceding(k) => v >= cur - k
                    CurrentRow => v >= cur
                    Following(k) => v >= cur + k
                    UnboundedFollowing => false
                  }
                  let ok_hi = match hi_b {
                    UnboundedPreceding => false
                    Preceding(k) => v <= cur - k
                    CurrentRow => v <= cur
                    Following(k) => v <= cur + k
                    UnboundedFollowing => true
                  }
                  if ok_lo && ok_hi {
                    idxs.push(j)
                  }
                }
              }
            }
        }
    }
    let sub = s.take(idxs)
    let val = match op {
      Sum => sub.sum()
      Mean => sub.mean()
      Min => sub.min()
      Max => sub.max()
      Count => @col.I64(sub.count().to_int64())
      NUnique => @col.I64(sub.n_unique().to_int64())
      Std => sub.std()
      First => if sub.len() > 0 { sub.get(0) } else { @col.Null }
      Last => if sub.len() > 0 { sub.get(sub.len() - 1) } else { @col.Null }
    }
    out.push(val)
  }
  let mut dt = @col.Float64
  for sc in out {
    if sc != @col.Null {
      dt = infer_scalar_dtype(sc)
      break
    }
  }
  @col.Series::from_scalars(s.name(), dt, out)
}
