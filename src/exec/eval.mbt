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
