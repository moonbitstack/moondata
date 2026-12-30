// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
fn scalar_to_db_value(s : @col.Scalar) -> @moondb.Value {
  match s {
    @col.Null => @moondb.Value::Null
    @col.Bool(b) => @moondb.Value::Bool(b)
    @col.I32(i) => @moondb.Value::Int(i)
    @col.I64(i) => @moondb.Value::Int64(i)
    @col.F32(f) => @moondb.Value::Float(f)
    @col.F64(d) => @moondb.Value::Double(d)
    @col.Str(t) | @col.Cat(_, t) => @moondb.Value::Text(t)
    @col.Date(d) => @moondb.Value::Int(d)
    @col.Timestamp(t) => @moondb.Value::Int64(t)
    @col.Binary(b) => @moondb.Value::Blob(b)
    @col.Vec(v) => @moondb.Value::Vector(FixedArray::from_array(v))
  }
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

///|
/// Bulk-ingest a `DataFrame` via `@moondb.AsyncBulkIngest::write_columns`.
pub async fn ingest_sql(
  ingest : &@moondb.AsyncBulkIngest,
  df : @col.DataFrame,
) -> Int64 {
  let names = df.column_names()
  let rows = to_value_rows(df)
  if rows.is_empty() {
    return 0L
  }
  ingest.write_columns(names, rows[:])
  let res = ingest.finish()
  res.rows_affected
}
