///|
fn check_pq_magic(bytes : BytesView) -> Int32 raise @col.Refused {
  let len = bytes.length()
  if len < 12 {
    raise @col.Malformed("Parquet buffer too short (\{len} bytes)")
  }
  for i = 0; i < 4; i = i + 1 {
    if bytes[i] != pq_magic[i] || bytes[len - 4 + i] != pq_magic[i] {
      raise @col.Malformed("invalid Parquet PAR1 magic")
    }
  }
  let flen = @fixed.read_u32(bytes, at=len - 8, order=@fixed.Little)
    .unwrap_or(0U)
    .reinterpret_as_int()
  if flen <= 0 || flen > len - 12 {
    raise @col.Malformed("invalid Parquet footer length \{flen}")
  }
  flen
}

///|
fn parse_pq_schema_elem(
  r : ThReader,
) -> (String, Int32?, Int32?, Int32?, Int32?) raise @col.Refused {
  let mut phys : Int32? = None
  let mut rep : Int32? = None
  let mut name = ""
  let mut num_children : Int32? = None
  let mut ct : Int32? = None
  r.last_ids.push(0)
  while true {
    match r.read_field() {
      None => break
      Some((1, T_I32)) => phys = Some(r.read_zigzag32())
      Some((3, T_I32)) => rep = Some(r.read_zigzag32())
      Some((4, T_BINARY)) => name = r.read_str()
      Some((5, T_I32)) => num_children = Some(r.read_zigzag32())
      Some((6, T_I32)) => ct = Some(r.read_zigzag32())
      Some((_, tc)) => r.skip_value(tc)
    }
  }
  let _ = r.last_ids.pop()
  (name, phys, rep, num_children, ct)
}

///|
fn parse_pq_stats(
  r : ThReader,
  dt : @col.DType,
) -> (Int64, @col.Scalar?, @col.Scalar?) raise @col.Refused {
  let mut null_count = 0L
  let mut min_raw : BytesView? = None
  let mut max_raw : BytesView? = None
  r.last_ids.push(0)
  while true {
    match r.read_field() {
      None => break
      Some((1, T_BINARY)) => {
        let v = r.read_binary()
        if max_raw is None {
          max_raw = Some(v)
        }
      }
      Some((2, T_BINARY)) => {
        let v = r.read_binary()
        if min_raw is None {
          min_raw = Some(v)
        }
      }
      Some((3, T_I64)) => null_count = r.read_zigzag64()
      Some((5, T_BINARY)) => max_raw = Some(r.read_binary())
      Some((6, T_BINARY)) => min_raw = Some(r.read_binary())
      Some((_, tc)) => r.skip_value(tc)
    }
  }
  let _ = r.last_ids.pop()
  (
    null_count,
    min_raw.bind(fn(b) { decode_stat_scalar(b, dt) }),
    max_raw.bind(fn(b) { decode_stat_scalar(b, dt) }),
  )
}

///|
fn parse_pq_col_chunk(
  r : ThReader,
  field : @col.Field,
) -> ParquetColumnStats raise @col.Refused {
  let mut file_offset = 0L
  let mut data_page_offset = 0L
  let mut dict_page_offset : Int64? = None
  let mut codec = Uncompressed
  let mut num_values = 0L
  let mut uncomp_size = 0L
  let mut comp_size = 0L
  let mut null_count = 0L
  let mut min_sc : @col.Scalar? = None
  let mut max_sc : @col.Scalar? = None
  r.last_ids.push(0)
  while true {
    match r.read_field() {
      None => break
      Some((2, T_I64)) => file_offset = r.read_zigzag64()
      Some((3, T_STRUCT)) => {
        r.last_ids.push(0)
        while true {
          match r.read_field() {
            None => break
            Some((4, T_I32)) => codec = pq_i32_to_codec(r.read_zigzag32())
            Some((5, T_I64)) => num_values = r.read_zigzag64()
            Some((6, T_I64)) => uncomp_size = r.read_zigzag64()
            Some((7, T_I64)) => comp_size = r.read_zigzag64()
            Some((9, T_I64)) => data_page_offset = r.read_zigzag64()
            Some((11, T_I64)) => dict_page_offset = Some(r.read_zigzag64())
            Some((12, T_STRUCT)) => {
              let (nc, mn, mx) = parse_pq_stats(r, field.dtype)
              null_count = nc
              min_sc = mn
              max_sc = mx
            }
            Some((_, tc)) => r.skip_value(tc)
          }
        }
        let _ = r.last_ids.pop()
      }
      Some((_, tc)) => r.skip_value(tc)
    }
  }
  let _ = r.last_ids.pop()
  {
    name: field.name,
    dtype: field.dtype,
    num_values,
    null_count,
    min: min_sc,
    max: max_sc,
    file_offset,
    data_page_offset,
    dictionary_page_offset: dict_page_offset,
    total_compressed_size: comp_size,
    total_uncompressed_size: uncomp_size,
    codec,
  }
}

///|
fn parse_pq_footer(footer : BytesView) -> ParquetMeta raise @col.Refused {
  let r = ThReader::new(footer)
  let mut version = 1
  let mut num_rows = 0L
  let fields : Array[@col.Field] = []
  let row_groups : Array[ParquetRowGroupMeta] = []
  while true {
    match r.read_field() {
      None => break
      Some((1, T_I32)) => version = r.read_zigzag32()
      Some((2, T_LIST)) => {
        let (_, count) = r.read_list_header()
        for i = 0; i < count; i = i + 1 {
          let (name, phys, rep, _, ct) = parse_pq_schema_elem(r)
          if i == 0 {
            continue
          }
          match phys {
            Some(p) => {
              let dt = pq_physical_to_dtype(p, ct)
              let nullable = rep.unwrap_or(PQ_REP_OPTIONAL) != PQ_REP_REQUIRED
              fields.push(@col.Field::new(name, dt, nullable~))
            }
            None => ()
          }
        }
      }
      Some((3, T_I64)) => num_rows = r.read_zigzag64()
      Some((4, T_LIST)) => {
        let (_, rg_count) = r.read_list_header()
        for _ in 0..<rg_count {
          let cols : Array[ParquetColumnStats] = []
          let mut total_byte_size = 0L
          let mut rg_rows = 0L
          r.last_ids.push(0)
          while true {
            match r.read_field() {
              None => break
              Some((1, T_LIST)) => {
                let (_, ccount) = r.read_list_header()
                for ci = 0; ci < ccount; ci = ci + 1 {
                  let field = if ci < fields.length() {
                    fields[ci]
                  } else {
                    @col.Field::new("col_\{ci}", @col.Binary)
                  }
                  cols.push(parse_pq_col_chunk(r, field))
                }
              }
              Some((2, T_I64)) => total_byte_size = r.read_zigzag64()
              Some((3, T_I64)) => rg_rows = r.read_zigzag64()
              Some((_, tc)) => r.skip_value(tc)
            }
          }
          let _ = r.last_ids.pop()
          row_groups.push({ num_rows: rg_rows, total_byte_size, columns: cols, })
        }
      }
      Some((_, tc)) => r.skip_value(tc)
    }
  }
  { version, num_rows, schema: @col.Schema::new(fields), row_groups, }
}

///|
/// Inspect Parquet footer schema, row counts, and per-row-group column statistics without decoding pages.
pub fn read_parquet_meta(bytes : BytesView) -> ParquetMeta raise @col.Refused {
  let flen = check_pq_magic(bytes)
  let footer_start = bytes.length() - 8 - flen
  parse_pq_footer(bytes[footer_start:bytes.length() - 8])
}

///|
fn rg_may_match(rg : ParquetRowGroupMeta, pred : ParquetPredicate) -> Bool {
  match pred {
    And(a, b) => rg_may_match(rg, a) && rg_may_match(rg, b)
    Gt(c, _) | Ge(c, _) | Lt(c, _) | Le(c, _) | Eq(c, _) =>
      match rg.columns.search_by(fn(col) { col.name == c }) {
        None => true
        Some(idx) =>
          page_may_match(rg.columns[idx].min, rg.columns[idx].max, c, pred)
      }
  }
}
