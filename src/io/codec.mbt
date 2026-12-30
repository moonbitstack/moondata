///|
fn pq_compress(bytes : Bytes, codec : ParquetCompression) -> Bytes {
  match codec {
    Uncompressed => bytes
    Snappy => @snappy.snappy(bytes[:])
    Gzip => @gzip.gzip(bytes[:])
    Zstd => @zstd.zstd(bytes[:])
  }
}

///|
fn pq_decompress(
  bytes : BytesView,
  codec : ParquetCompression,
  expected_size : Int32,
  limit : Int32,
) -> Bytes raise @col.Refused {
  if expected_size < 0 || expected_size > limit {
    raise @col.Exceeded(limit~, got=expected_size)
  }
  match codec {
    Uncompressed => bytes.to_owned()
    Snappy =>
      @snappy.unsnappy(bytes, limit~) catch {
        @moonzip.Exceeded(limit~) =>
          raise @col.Exceeded(limit~, got=expected_size)
        _ => raise @col.Malformed("Parquet Snappy decompression failed")
      }
    Gzip =>
      @gzip.gunzip(bytes, limit~) catch {
        @moonzip.Exceeded(limit~) =>
          raise @col.Exceeded(limit~, got=expected_size)
        _ => raise @col.Malformed("Parquet Gzip decompression failed")
      }
    Zstd =>
      @zstd.unzstd(bytes, limit~) catch {
        @moonzip.Exceeded(limit~) =>
          raise @col.Exceeded(limit~, got=expected_size)
        _ => raise @col.Malformed("Parquet Zstd decompression failed")
      }
  }
}

///|
fn pq_dtype_physical(dt : @col.DType) -> (Int32, Int32?) {
  match dt {
    @col.Bool => (PQ_TYPE_BOOL, None)
    @col.Int32 => (PQ_TYPE_INT32, None)
    @col.Date => (PQ_TYPE_INT32, Some(PQ_CT_DATE))
    @col.Int64 => (PQ_TYPE_INT64, None)
    @col.Timestamp => (PQ_TYPE_INT64, Some(PQ_CT_TS_MILLIS))
    @col.Float32 => (PQ_TYPE_FLOAT, None)
    @col.Float64 => (PQ_TYPE_DOUBLE, None)
    @col.Str | @col.Categorical => (PQ_TYPE_BYTE_ARRAY, Some(PQ_CT_UTF8))
    @col.Binary | @col.FixedList(_) => (PQ_TYPE_BYTE_ARRAY, None)
  }
}

///|
fn pq_physical_to_dtype(
  phys : Int32,
  ct : Int32?,
) -> @col.DType raise @col.Refused {
  match (phys, ct) {
    (PQ_TYPE_BOOL, _) => @col.Bool
    (PQ_TYPE_INT32, Some(PQ_CT_DATE)) => @col.Date
    (PQ_TYPE_INT32, _) => @col.Int32
    (PQ_TYPE_INT64, Some(PQ_CT_TS_MILLIS)) => @col.Timestamp
    (PQ_TYPE_INT64, Some(PQ_CT_TS_MICROS)) => @col.Timestamp
    (PQ_TYPE_INT64, _) => @col.Int64
    (PQ_TYPE_FLOAT, _) => @col.Float32
    (PQ_TYPE_DOUBLE, _) => @col.Float64
    (PQ_TYPE_BYTE_ARRAY, Some(PQ_CT_UTF8)) => @col.Str
    (PQ_TYPE_BYTE_ARRAY, _) => @col.Binary
    _ => raise @col.Malformed("unsupported Parquet physical type \{phys}")
  }
}

///|
/// Return `true` when a `[min, max]` stats range may contain rows satisfying `pred`.
pub fn page_may_match(
  min : @col.Scalar?,
  max : @col.Scalar?,
  col_name : String,
  pred : ParquetPredicate,
) -> Bool {
  match pred {
    And(a, b) =>
      page_may_match(min, max, col_name, a) &&
      page_may_match(min, max, col_name, b)
    Gt(c, val) =>
      if c != col_name {
        true
      } else {
        match max {
          Some(mx) => mx.compare(val) > 0
          None => true
        }
      }
    Ge(c, val) =>
      if c != col_name {
        true
      } else {
        match max {
          Some(mx) => mx.compare(val) >= 0
          None => true
        }
      }
    Lt(c, val) =>
      if c != col_name {
        true
      } else {
        match min {
          Some(mn) => mn.compare(val) < 0
          None => true
        }
      }
    Le(c, val) =>
      if c != col_name {
        true
      } else {
        match min {
          Some(mn) => mn.compare(val) <= 0
          None => true
        }
      }
    Eq(c, val) =>
      if c != col_name {
        true
      } else {
        let ok_min = match min {
          Some(mn) => val.compare(mn) >= 0
          None => true
        }
        let ok_max = match max {
          Some(mx) => val.compare(mx) <= 0
          None => true
        }
        ok_min && ok_max
      }
  }
}
