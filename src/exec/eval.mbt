///|
fn series_from_scalar(
  name : String,
  scalar : @col.Scalar,
  len : Int32,
) -> @col.Series raise @col.Refused {
  let dtype = match scalar {
    @col.Null => @col.DType::Str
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
  }
  @col.Series::from_scalars(name, dtype, Array::make(len, scalar))
}

///|
fn binary_arith_dtype(a : @col.DType, b : @col.DType) -> @col.DType {
  if a == @col.Float64 || b == @col.Float64 {
    @col.Float64
  } else if a == @col.Int64 && b == @col.Int64 {
    @col.Int64
  } else {
    @col.Float64
  }
}

///|
fn eval_agg_scalar(
  df : @col.DataFrame,
  op : @expr.AggOp,
  inner : @expr.Expr,
) -> @col.Scalar raise @col.Refused {
  let s = eval_expr(df, inner)
  match op {
    Sum => s.sum()
    Mean => s.mean()
    Min => s.min()
    Max => s.max()
    Count => @col.I64(s.count().to_int64())
    NUnique => @col.I64(s.n_unique().to_int64())
    Std => s.std()
    First => if s.len() > 0 { s.get(0) } else { @col.Null }
    Last => if s.len() > 0 { s.get(s.len() - 1) } else { @col.Null }
  }
}

///|
/// Evaluate an aggregate or scalar-producing expression over `df`.
pub fn eval_agg(
  df : @col.DataFrame,
  expr : @expr.Expr,
) -> @col.Scalar raise @col.Refused {
  match expr {
    Alias(inner, _) => eval_agg(df, inner)
    Agg(op, inner) => eval_agg_scalar(df, op, inner)
    Lit(s) => s
    Unary(op, inner) => {
      let v = eval_agg(df, inner)
      let one = series_from_scalar("_", v, 1)
      let tmp = @col.DataFrame::new([one])
      eval_expr(tmp, Unary(op, Col("_"))).get(0)
    }
    Binary(op, left, right) => {
      let lv = eval_agg(df, left)
      let rv = eval_agg(df, right)
      let tmp = @col.DataFrame::new([
        series_from_scalar("_l", lv, 1),
        series_from_scalar("_r", rv, 1),
      ])
      eval_expr(tmp, Binary(op, Col("_l"), Col("_r"))).get(0)
    }
    Cast(inner, dtype) => {
      let v = eval_agg(df, inner)
      series_from_scalar("_", v, 1).cast(dtype).get(0)
    }
    other => {
      let s = eval_expr(df, other)
      if s.len() > 0 {
        s.get(0)
      } else {
        @col.Null
      }
    }
  }
}

///|
fn partition_key(
  df : @col.DataFrame,
  cols : Array[String],
  row : Int32,
) -> String raise @col.Refused {
  let sb = StringBuilder()
  for i, name in cols {
    if i > 0 {
      sb.write_char('\u{001f}')
    }
    let s = df.column(name)
    if s.is_null(row) {
      sb.write_string("\u{0000}N")
    } else {
      sb.write_string("V:" + s.get(row).to_display())
    }
  }
  sb.to_string()
}

///|
/// Vectorized expression evaluation over `df`.
pub fn eval_expr(
  df : @col.DataFrame,
  expr : @expr.Expr,
) -> @col.Series raise @col.Refused {
  let n = df.height()
  let out_name = @expr.output_name(expr)
  match expr {
    Col(name) => df.column(name)
    Lit(s) => series_from_scalar(out_name, s, n)
    Alias(inner, name) => eval_expr(df, inner).rename(name)
    Cast(inner, dtype) => eval_expr(df, inner).cast(dtype)
    RollingMean(inner, w) => eval_expr(df, inner).rolling_mean(w)
    RollingSum(inner, w) => eval_expr(df, inner).rolling_sum(w)
    Shift(inner, off) => eval_expr(df, inner).shift(off)
    Rank(inner) => eval_expr(df, inner).rank()
    Agg(op, inner) => {
      let scalar = eval_agg_scalar(df, op, inner)
      series_from_scalar(out_name, scalar, n)
    }
    Unary(op, inner) => {
      let s = eval_expr(df, inner)
      match op {
        IsNull => {
          let out : Array[Bool] = []
          for i in 0..<n {
            out.push(s.is_null(i))
          }
          @col.Series::from_bool(out_name, out)
        }
        IsNotNull => {
          let out : Array[Bool] = []
          for i in 0..<n {
            out.push(!s.is_null(i))
          }
          @col.Series::from_bool(out_name, out)
        }
        Not => {
          let out : Array[Bool?] = []
          for i in 0..<n {
            match s.get(i).as_bool() {
              Some(b) => out.push(Some(!b))
              None => out.push(None)
            }
          }
          @col.Series::from_bool_opt(out_name, out)
        }
        Neg => {
          let out : Array[@col.Scalar] = []
          for i in 0..<n {
            match s.get(i) {
              @col.Null => out.push(@col.Null)
              @col.I64(v) => out.push(@col.I64(-v))
              @col.F64(v) => out.push(@col.F64(-v))
              _ => raise @col.TypeMismatch("cannot negate non-numeric column")
            }
          }
          @col.Series::from_scalars(out_name, s.dtype(), out)
        }
        Abs => {
          let out : Array[@col.Scalar] = []
          for i in 0..<n {
            match s.get(i) {
              @col.Null => out.push(@col.Null)
              @col.I64(v) => out.push(@col.I64(if v < 0L { -v } else { v }))
              @col.F64(v) => out.push(@col.F64(if v < 0.0 { -v } else { v }))
              _ =>
                raise @col.TypeMismatch("cannot take abs of non-numeric column")
            }
          }
          @col.Series::from_scalars(out_name, s.dtype(), out)
        }
      }
    }
    Binary(op, left, right) => {
      let ls = eval_expr(df, left)
      let rs = eval_expr(df, right)
      match op {
        Add | Sub | Mul | Div => {
          let dtype = if op == Div {
            @col.Float64
          } else {
            binary_arith_dtype(ls.dtype(), rs.dtype())
          }
          let out : Array[@col.Scalar] = []
          for i in 0..<n {
            let a = ls.get(i)
            let b = rs.get(i)
            if a == @col.Null || b == @col.Null {
              out.push(@col.Null)
            } else if dtype == @col.Int64 {
              match (a.as_i64(), b.as_i64()) {
                (Some(ia), Some(ib)) =>
                  out.push(
                    @col.I64(
                      match op {
                        Add => ia + ib
                        Sub => ia - ib
                        _ => ia * ib
                      },
                    ),
                  )
                _ =>
                  raise @col.TypeMismatch("arithmetic requires numeric values")
              }
            } else {
              match (a.as_f64(), b.as_f64()) {
                (Some(fa), Some(fb)) =>
                  match op {
                    Add => out.push(@col.F64(fa + fb))
                    Sub => out.push(@col.F64(fa - fb))
                    Mul => out.push(@col.F64(fa * fb))
                    Div =>
                      out.push(
                        if fb == 0.0 {
                          @col.Null
                        } else {
                          @col.F64(fa / fb)
                        },
                      )
                    _ => ()
                  }
                _ =>
                  raise @col.TypeMismatch("arithmetic requires numeric values")
              }
            }
          }
          @col.Series::from_scalars(out_name, dtype, out)
        }
        Eq | Ne | Lt | Le | Gt | Ge => {
          let out : Array[Bool?] = []
          for i in 0..<n {
            let a = ls.get(i)
            let b = rs.get(i)
            if a == @col.Null || b == @col.Null {
              out.push(None)
            } else {
              let cmp = a.compare(b)
              let res = match op {
                Eq => cmp == 0
                Ne => cmp != 0
                Lt => cmp < 0
                Le => cmp <= 0
                Gt => cmp > 0
                Ge => cmp >= 0
                _ => false
              }
              out.push(Some(res))
            }
          }
          @col.Series::from_bool_opt(out_name, out)
        }
        And | Or => {
          let out : Array[Bool?] = []
          for i in 0..<n {
            let a = ls.get(i).as_bool()
            let b = rs.get(i).as_bool()
            match op {
              And =>
                match (a, b) {
                  (Some(false), _) | (_, Some(false)) => out.push(Some(false))
                  (Some(true), Some(true)) => out.push(Some(true))
                  _ => out.push(None)
                }
              _ =>
                match (a, b) {
                  (Some(true), _) | (_, Some(true)) => out.push(Some(true))
                  (Some(false), Some(false)) => out.push(Some(false))
                  _ => out.push(None)
                }
            }
          }
          @col.Series::from_bool_opt(out_name, out)
        }
      }
    }
    FillNull(inner, val) => {
      let s = eval_expr(df, inner)
      let v = eval_expr(df, val)
      let out : Array[@col.Scalar] = []
      for i in 0..<n {
        let cur = s.get(i)
        out.push(if cur == @col.Null { v.get(i) } else { cur })
      }
      @col.Series::from_scalars(out_name, s.dtype(), out)
    }
    When(cond~, then_expr~, otherwise_expr~) => {
      let cs = eval_expr(df, cond)
      let ts = eval_expr(df, then_expr)
      let os = eval_expr(df, otherwise_expr)
      let dtype = if ts.dtype() != @col.Str || os.dtype() == @col.Str {
        ts.dtype()
      } else {
        os.dtype()
      }
      let out : Array[@col.Scalar] = []
      for i in 0..<n {
        let pick = match cs.get(i).as_bool() {
          Some(true) => ts.get(i)
          _ => os.get(i)
        }
        out.push(pick)
      }
      @col.Series::from_scalars(out_name, dtype, out)
    }
    Over(inner, part_cols) => {
      if part_cols.is_empty() || n == 0 {
        return eval_expr(df, inner)
      }
      let groups : Map[String, Array[Int32]] = Map([])
      let order : Array[String] = []
      for r in 0..<n {
        let key = partition_key(df, part_cols, r)
        match groups.get(key) {
          Some(arr) => arr.push(r)
          None => {
            groups[key] = [r]
            order.push(key)
          }
        }
      }
      let results : Array[@col.Scalar] = Array::make(n, @col.Null)
      let mut out_dtype = @col.Float64
      for key in order {
        let rows = groups.get(key).unwrap()
        let sub_df = df.take(rows)
        let sub_series = eval_expr(sub_df, inner)
        out_dtype = sub_series.dtype()
        for pos, orig_row in rows {
          results[orig_row] = sub_series.get(pos)
        }
      }
      @col.Series::from_scalars(out_name, out_dtype, results)
    }
    StrApply(op, inner) => {
      let s = eval_expr(df, inner)
      eval_str_op(out_name, s, op, n)
    }
    DtApply(op, inner) => {
      let s = eval_expr(df, inner)
      eval_dt_op(out_name, s, op, n)
    }
    DtDiff(left, right, unit) => {
      let ls = eval_expr(df, left)
      let rs = eval_expr(df, right)
      eval_dt_diff(out_name, ls, rs, unit, n)
    }
  }
}

///|
fn replace_all_str(src : String, from : String, to : String) -> String {
  if from.is_empty() {
    return src
  }
  src.replace_all(old=from, new=to)
}

///|
fn slice_codepoints(src : String, start : Int32, end : Int32?) -> String {
  let chars : Array[Char] = []
  for ch in src {
    chars.push(ch)
  }
  let len = chars.length()
  let lo = if start < 0 {
    let adjusted = len + start
    if adjusted < 0 {
      0
    } else {
      adjusted
    }
  } else if start > len {
    len
  } else {
    start
  }
  let hi = match end {
    None => len
    Some(e) => {
      let raw = if e < 0 { len + e } else { e }
      if raw < lo {
        lo
      } else if raw > len {
        len
      } else {
        raw
      }
    }
  }
  let sb = StringBuilder()
  for i = lo; i < hi; i = i + 1 {
    sb.write_char(chars[i])
  }
  sb.to_string()
}

///|
fn eval_str_op(
  out_name : String,
  s : @col.Series,
  op : @expr.StrOp,
  n : Int32,
) -> @col.Series raise @col.Refused {
  match op {
    Contains(pat) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.contains(pat)))
          _ => raise @col.TypeMismatch("str_contains requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    StartsWith(prefix) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.has_prefix(prefix)))
          _ => raise @col.TypeMismatch("str_starts_with requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    EndsWith(suffix) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.has_suffix(suffix)))
          _ => raise @col.TypeMismatch("str_ends_with requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    Replace(from, to) => {
      let out : Array[String?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) =>
            out.push(Some(replace_all_str(t, from, to)))
          _ => raise @col.TypeMismatch("str_replace requires string column")
        }
      }
      @col.Series::from_str_opt(out_name, out)
    }
    Len => {
      let out : Array[Int64?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => {
            let mut cnt = 0L
            for _ in t {
              cnt = cnt + 1L
            }
            out.push(Some(cnt))
          }
          _ => raise @col.TypeMismatch("str_len requires string column")
        }
      }
      @col.Series::from_i64_opt(out_name, out)
    }
    Slice(start, end) => {
      let out : Array[String?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) =>
            out.push(Some(slice_codepoints(t, start, end)))
          _ => raise @col.TypeMismatch("str_slice requires string column")
        }
      }
      @col.Series::from_str_opt(out_name, out)
    }
  }
}

///|
fn floor_div_i64(a : Int64, b : Int64) -> Int64 {
  let q = a / b
  let r = a % b
  if r < 0L {
    q - 1L
  } else {
    q
  }
}

///|
fn scalar_to_date_time(
  sc : @col.Scalar,
) -> (@moondate.Date, @moondate.Time, Int64, Bool) raise @col.Refused {
  match sc {
    @col.Date(days) => {
      let d = @moondate.Date::of_days(days)
      (d, @moondate.midnight, days.to_int64() * 86_400_000L, true)
    }
    @col.Timestamp(ms) => {
      let secs = floor_div_i64(ms, 1000L)
      let rem_ms = (ms - secs * 1000L).to_int()
      let m = @moondate.Moment::of_epoch(
        secs,
        nano=rem_ms * 1_000_000,
        zone=@moondate.Utc,
      )
      match m.date() {
        Some(d) => (d, m.time(), ms, false)
        None => raise @col.Malformed("invalid timestamp value \{ms}")
      }
    }
    _ =>
      raise @col.TypeMismatch("datetime expression requires Date or Timestamp")
  }
}

///|
fn eval_dt_op(
  out_name : String,
  s : @col.Series,
  op : @expr.DtOp,
  n : Int32,
) -> @col.Series raise @col.Refused {
  match op {
    Truncate(unit) => {
      let is_date = s.dtype() == @col.Date
      let out : Array[@col.Scalar] = []
      for i in 0..<n {
        let sc = s.get(i)
        if sc == @col.Null {
          out.push(@col.Null)
        } else {
          let (d, t, ms, _) = scalar_to_date_time(sc)
          match unit {
            Year => {
              let td = @moondate.Date::new(d.year, 1, 1) catch {
                _ => raise @col.Malformed("invalid year truncation")
              }
              if is_date {
                out.push(@col.Date(td.days()))
              } else {
                out.push(@col.Timestamp(td.days().to_int64() * 86_400_000L))
              }
            }
            Month => {
              let td = @moondate.Date::new(d.year, d.month, 1) catch {
                _ => raise @col.Malformed("invalid month truncation")
              }
              if is_date {
                out.push(@col.Date(td.days()))
              } else {
                out.push(@col.Timestamp(td.days().to_int64() * 86_400_000L))
              }
            }
            Day =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(d.days().to_int64() * 86_400_000L))
              }
            Hour =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                let base = d.days().to_int64() * 86_400_000L
                out.push(@col.Timestamp(base + t.hour.to_int64() * 3_600_000L))
              }
            Minute =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                let base = d.days().to_int64() * 86_400_000L
                out.push(
                  @col.Timestamp(
                    base +
                    t.hour.to_int64() * 3_600_000L +
                    t.minute.to_int64() * 60_000L,
                  ),
                )
              }
            Second =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(floor_div_i64(ms, 1000L) * 1000L))
              }
            Millisecond =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(ms))
              }
          }
        }
      }
      @col.Series::from_scalars(out_name, s.dtype(), out)
    }
    _ => {
      let out : Array[Int64?] = []
      for i in 0..<n {
        let sc = s.get(i)
        if sc == @col.Null {
          out.push(None)
        } else {
          let (d, t, _, _) = scalar_to_date_time(sc)
          let v : Int64 = match op {
            Year => d.year.to_int64()
            Month => d.month.to_int64()
            Day => d.day.to_int64()
            Hour => t.hour.to_int64()
            Weekday => d.isoweekday().to_int64()
            Truncate(_) => 0L
          }
          out.push(Some(v))
        }
      }
      @col.Series::from_i64_opt(out_name, out)
    }
  }
}

///|
fn eval_dt_diff(
  out_name : String,
  ls : @col.Series,
  rs : @col.Series,
  unit : @expr.DtUnit,
  n : Int32,
) -> @col.Series raise @col.Refused {
  let out : Array[Int64?] = []
  for i in 0..<n {
    let a = ls.get(i)
    let b = rs.get(i)
    if a == @col.Null || b == @col.Null {
      out.push(None)
    } else {
      let (da, _, msa, _) = scalar_to_date_time(a)
      let (db, _, msb, _) = scalar_to_date_time(b)
      let diff_ms = msa - msb
      let val : Int64 = match unit {
        Year => (da.year - db.year).to_int64()
        Month => ((da.year - db.year) * 12 + (da.month - db.month)).to_int64()
        Day => (da.days() - db.days()).to_int64()
        Hour => diff_ms / 3_600_000L
        Minute => diff_ms / 60_000L
        Second => diff_ms / 1000L
        Millisecond => diff_ms
      }
      out.push(Some(val))
    }
  }
  @col.Series::from_i64_opt(out_name, out)
}
