// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Execute a SQL query on any `@moondb.AsyncArrowSource` and decode the returned
/// 64-byte aligned Apache Arrow IPC chunks directly into a `DataFrame` without
/// per-row `Value` boxing.
pub async fn scan_sql_arrow(
  source : &@moondb.AsyncArrowSource,
  sql : String,
  params~ : Array[@moondb.Value] = [],
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame {
  let chunks = source.query_arrow_ipc(sql, params)
  if chunks.is_empty() {
    return @col.DataFrame::empty()
  }
  let mut acc = @col.DataFrame::empty()
  for chunk in chunks {
    let df = @io.read_arrow_stream(chunk, limit~)
    acc = acc.vstack(df)
  }
  acc
}
