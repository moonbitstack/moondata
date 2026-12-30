// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
fn db_value_to_scalar(v : @moondb.Value) -> @col.Scalar {
  match v {
    @moondb.Value::Null => @col.Null
    @moondb.Value::Bool(b) => @col.Bool(b)
    @moondb.Value::Int(i) => @col.I32(i)
    @moondb.Value::Int64(i) => @col.I64(i)
    @moondb.Value::Float(f) => @col.F32(f)
    @moondb.Value::Double(d) => @col.F64(d)
    @moondb.Value::Vector(xs) => {
      let arr : Array[Float] = Array(capacity=xs.length())
      for x in xs {
        arr.push(x)
      }
      @col.Vec(arr)
    }
    @moondb.Value::Text(s)
    | @moondb.Value::Time(s)
    | @moondb.Value::Numeric(s)
    | @moondb.Value::Json(s) => @col.Str(s)
    @moondb.Value::Blob(b) | @moondb.Value::Uuid(b) => @col.Binary(b)
    @moondb.Value::Array(arr) => @col.Str("<array:\{arr.length()}>")
  }
}

///|
fn infer_dtype_from_db(v : @moondb.Value) -> @col.DType {
  match v {
    @moondb.Value::Bool(_) => @col.Bool
    @moondb.Value::Int(_) => @col.Int32
    @moondb.Value::Int64(_) => @col.Int64
    @moondb.Value::Float(_) => @col.Float32
    @moondb.Value::Double(_) => @col.Float64
    @moondb.Value::Vector(xs) => @col.FixedList(xs.length())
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
/// Stream rows from an `@moondb.AsyncDriver` cursor in bounded batches of `batch_size`.
pub async fn scan_sql(
  driver : &@moondb.AsyncDriver,
  sql : String,
  names : Array[String],
  batch_size~ : Int32 = 1024,
  params~ : Array[@moondb.Value] = [],
  on_batch : (@col.DataFrame) -> Unit raise @col.Refused,
) -> Int64 {
  let cursor = driver.query_stream(sql, params)
  let step = if batch_size < 1 { 1 } else { batch_size }
  let mut total = 0L
  while true {
    let batch = cursor.fetch_many(step)
    if batch.is_empty() {
      break
    }
    total = total + batch.length().to_int64()
    on_batch(from_rows(names, batch))
  }
  cursor.close()
  total
}
