// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
fn db_value_to_scalar(v : @moondb.Value) -> @col.Scalar {
  match v {
    @moondb.Value::Null => @col.Null
    @moondb.Value::Bool(b) => @col.Bool(b)
    @moondb.Value::Int(i) => @col.I32(i)
    @moondb.Value::Int64(i) => @col.I64(i)
    @moondb.Value::Double(d) => @col.F64(d)
    @moondb.Value::Text(s)
    | @moondb.Value::Time(s)
    | @moondb.Value::Numeric(s)
    | @moondb.Value::Json(s) => @col.Str(s)
    @moondb.Value::Blob(b) | @moondb.Value::Uuid(b) => @col.Binary(b)
    @moondb.Value::Array(arr) => @col.Str("<array:\{arr.length()}>")
  }
}

///|
fn scalar_to_db_value(s : @col.Scalar) -> @moondb.Value {
  match s {
    @col.Null => @moondb.Value::Null
    @col.Bool(b) => @moondb.Value::Bool(b)
    @col.I32(i) => @moondb.Value::Int(i)
    @col.I64(i) => @moondb.Value::Int64(i)
    @col.F32(f) => @moondb.Value::Double(f.to_double())
    @col.F64(d) => @moondb.Value::Double(d)
    @col.Str(t) | @col.Cat(_, t) => @moondb.Value::Text(t)
    @col.Date(d) => @moondb.Value::Int(d)
    @col.Timestamp(t) => @moondb.Value::Int64(t)
    @col.Binary(b) => @moondb.Value::Blob(b)
    @col.Vec(_) => @moondb.Value::Text(s.to_display())
  }
}

///|
fn infer_dtype_from_db(v : @moondb.Value) -> @col.DType {
  match v {
    @moondb.Value::Bool(_) => @col.Bool
    @moondb.Value::Int(_) => @col.Int32
    @moondb.Value::Int64(_) => @col.Int64
    @moondb.Value::Double(_) => @col.Float64
    @moondb.Value::Blob(_) | @moondb.Value::Uuid(_) => @col.Binary
    _ => @col.DType::Str
  }
}

///|
/// Convert `moondb.Row` results into a `DataFrame`.
pub fn from_rows(
  names : Array[String],
  rows : Array[@moondb.Row],
) -> @col.DataFrame raise @col.Refused {
  if names.is_empty() || rows.is_empty() {
    return @col.DataFrame::empty()
  }
  let width = names.length()
  let series : Array[@col.Series] = []
  for c in 0..<width {
    let mut dt = @col.DType::Str
    let col_scalars : Array[@col.Scalar] = []
    for row in rows {
      let val = row.get(c) catch {
        err => raise @col.Malformed(err.to_string())
      }
      if dt == @col.DType::Str && !(val is @moondb.Value::Null) {
        dt = infer_dtype_from_db(val)
      }
      col_scalars.push(db_value_to_scalar(val))
    }
    series.push(@col.Series::from_scalars(names[c], dt, col_scalars))
  }
  @col.DataFrame::new(series)
}

///|
/// Convert a `DataFrame` into parameter rows of `@moondb.Value` for batched `INSERT`.
pub fn to_value_rows(df : @col.DataFrame) -> Array[Array[@moondb.Value]] {
  let cols = df.columns()
  let out : Array[Array[@moondb.Value]] = []
  for r in 0..<df.height() {
    let row : Array[@moondb.Value] = []
    for s in cols {
      row.push(
        if s.is_null(r) {
          @moondb.Value::Null
        } else {
          scalar_to_db_value(s.get(r))
        },
      )
    }
    out.push(row)
  }
  out
}

///|
/// Execute a SQL query against any `@moondb.AsyncDriver` and materialise a `DataFrame`.
pub async fn read_sql(
  driver : &@moondb.AsyncDriver,
  sql : String,
  names : Array[String],
  params~ : Array[@moondb.Value] = [],
) -> @col.DataFrame {
  let rows = driver.query(sql, params)
  from_rows(names, rows)
}

///|
/// Insert all rows of a `DataFrame` into `driver` using `sql` (one `execute` per row).
pub async fn write_sql(
  driver : &@moondb.AsyncDriver,
  sql : String,
  df : @col.DataFrame,
) -> Int64 {
  let mut affected = 0L
  for params in to_value_rows(df) {
    let res = driver.execute(sql, params)
    affected = affected + res.rows_affected
  }
  affected
}
