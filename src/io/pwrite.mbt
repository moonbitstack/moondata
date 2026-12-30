///|
fn write_page_header(
  page_type : Int32,
  uncomp_size : Int32,
  comp_size : Int32,
  num_values : Int32,
  encoding : Int32,
  num_nulls~ : Int32 = 0,
  def_len~ : Int32 = 0,
) -> Bytes {
  let w = ThWriter::new()
  w.write_i32(1, page_type)
  w.write_i32(2, uncomp_size)
  w.write_i32(3, comp_size)
  if page_type == PQ_PAGE_DICT {
    w.begin_struct(7)
    w.write_i32(1, num_values)
    w.write_i32(2, encoding)
    w.end_struct()
  } else if page_type == PQ_PAGE_DATA_V2 {
    w.begin_struct(8)
    w.write_i32(1, num_values)
    w.write_i32(2, num_nulls)
    w.write_i32(3, num_values)
    w.write_i32(4, encoding)
    w.write_i32(5, def_len)
    w.write_i32(6, 0)
    w.end_struct()
  } else {
    w.begin_struct(5)
    w.write_i32(1, num_values)
    w.write_i32(2, encoding)
    w.write_i32(3, PQ_ENC_RLE)
    w.write_i32(4, PQ_ENC_RLE)
    w.end_struct()
  }
  w.finish()
}

///|
priv struct EncodedChunk {
  name : String
  dtype : @col.DType
  num_values : Int64
  null_count : Int64
  min_bytes : Bytes?
  max_bytes : Bytes?
  file_offset : Int64
  data_page_offset : Int64
  dict_page_offset : Int64?
  uncomp_size : Int64
  comp_size : Int64
  encodings : Array[Int32]
}

///|
fn encode_column_chunk(
  out : @buffer.Buffer,
  s : @col.Series,
  options : ParquetOptions,
) -> EncodedChunk {
  let n = s.len()
  let dt = s.dtype()
  let def_levels : Array[Int32] = Array(capacity=n)
  let non_null : Array[@col.Scalar] = []
  let mut null_count = 0L
  let mut min_sc : @col.Scalar? = None
  let mut max_sc : @col.Scalar? = None
  for r = 0; r < n; r = r + 1 {
    if s.is_null(r) {
      def_levels.push(0)
      null_count = null_count + 1L
    } else {
      def_levels.push(1)
      let sc = s.get(r)
      non_null.push(sc)
      match min_sc {
        None => min_sc = Some(sc)
        Some(m) => if sc.compare(m) < 0 { min_sc = Some(sc) }
      }
      match max_sc {
        None => max_sc = Some(sc)
        Some(m) => if sc.compare(m) > 0 { max_sc = Some(sc) }
      }
    }
  }
  let def_buf = Buffer()
  write_rle_u32(def_buf, def_levels, 1)
  let def_bytes = def_buf.to_bytes()

  let use_dict = options.dictionary &&
    (dt == @col.Categorical || dt == @col.Str) &&
    !non_null.is_empty()
  let dict_vals : Array[@col.Scalar] = []
  let dict_idx_map : Map[String, Int32] = Map([])
  let dict_indices : Array[Int32] = []
  if use_dict {
    for sc in non_null {
      let key = sc.to_display()
      match dict_idx_map.get(key) {
        Some(id) => dict_indices.push(id)
        None => {
          let id = dict_vals.length()
          dict_vals.push(sc)
          dict_idx_map[key] = id
          dict_indices.push(id)
        }
      }
    }
  }
  let actually_dict = use_dict &&
    (dt == @col.Categorical || dict_vals.length() * 2 <= non_null.length())

  let start_offset = out.length().to_int64()
  let mut total_uncomp = 0L
  let mut total_comp = 0L
  let mut dict_offset : Int64? = None
  let encodings : Array[Int32] = [PQ_ENC_RLE]

  if actually_dict {
    let d_buf = Buffer()
    for dv in dict_vals {
      encode_plain_value(d_buf, dv, dt)
    }
    let d_raw = d_buf.to_bytes()
    let d_comp = pq_compress(d_raw, options.compression)
    let d_hdr = write_page_header(
      PQ_PAGE_DICT,
      d_raw.length(),
      d_comp.length(),
      dict_vals.length(),
      PQ_ENC_PLAIN,
    )
    dict_offset = Some(out.length().to_int64())
    out.write_bytesview(d_hdr[:])
    out.write_bytesview(d_comp[:])
    total_uncomp = total_uncomp +
      d_hdr.length().to_int64() +
      d_raw.length().to_int64()
    total_comp = total_comp +
      d_hdr.length().to_int64() +
      d_comp.length().to_int64()
    encodings.push(PQ_ENC_RLE_DICT)
  }

  let data_offset = out.length().to_int64()
  let v_buf = Buffer()
  let bss_width = match dt {
    @col.Float32 => 4
    @col.Float64 => 8
    _ => 0
  }
  let data_encoding = if actually_dict {
    let bw = pq_bit_width(
      if dict_vals.length() <= 1 {
        1
      } else {
        dict_vals.length() - 1
      },
    )
    v_buf.write_byte(bw.to_byte())
    write_rle_u32(v_buf, dict_indices, bw)
    PQ_ENC_RLE_DICT
  } else if dt == @col.Bool {
    let mut byte_val = 0U
    let mut bit_idx = 0
    for sc in non_null {
      let b = match sc {
        @col.Bool(v) => v
        _ => false
      }
      if b {
        byte_val = byte_val | (1U << bit_idx)
      }
      bit_idx = bit_idx + 1
      if bit_idx == 8 {
        v_buf.write_byte(byte_val.to_byte())
        byte_val = 0U
        bit_idx = 0
      }
    }
    if bit_idx > 0 {
      v_buf.write_byte(byte_val.to_byte())
    }
    PQ_ENC_PLAIN
  } else if options.byte_stream_split && bss_width > 0 && !non_null.is_empty() {
    let plain = Buffer()
    for sc in non_null {
      encode_plain_value(plain, sc, dt)
    }
    let split = encode_byte_stream_split(plain.to_bytes()[:], bss_width)
    v_buf.write_bytesview(split[:])
    PQ_ENC_BYTE_STREAM_SPLIT
  } else {
    for sc in non_null {
      encode_plain_value(v_buf, sc, dt)
    }
    PQ_ENC_PLAIN
  }
  if !actually_dict {
    encodings.push(data_encoding)
  }

  let v_raw = v_buf.to_bytes()
  if options.data_page_v2 {
    let v_comp = pq_compress(v_raw, options.compression)
    let p_hdr = write_page_header(
      PQ_PAGE_DATA_V2,
      def_bytes.length() + v_raw.length(),
      def_bytes.length() + v_comp.length(),
      n,
      data_encoding,
      num_nulls=null_count.to_int(),
      def_len=def_bytes.length(),
    )
    out.write_bytesview(p_hdr[:])
    out.write_bytesview(def_bytes[:])
    out.write_bytesview(v_comp[:])
    total_uncomp = total_uncomp +
      p_hdr.length().to_int64() +
      def_bytes.length().to_int64() +
      v_raw.length().to_int64()
    total_comp = total_comp +
      p_hdr.length().to_int64() +
      def_bytes.length().to_int64() +
      v_comp.length().to_int64()
  } else {
    let p_buf = Buffer()
    @fixed.write_u32(
      p_buf,
      def_bytes.length().reinterpret_as_uint(),
      order=@fixed.Little,
    )
    p_buf.write_bytesview(def_bytes[:])
    p_buf.write_bytesview(v_raw[:])
    let p_raw = p_buf.to_bytes()
    let p_comp = pq_compress(p_raw, options.compression)
    let p_hdr = write_page_header(
      PQ_PAGE_DATA,
      p_raw.length(),
      p_comp.length(),
      n,
      data_encoding,
    )
    out.write_bytesview(p_hdr[:])
    out.write_bytesview(p_comp[:])
    total_uncomp = total_uncomp +
      p_hdr.length().to_int64() +
      p_raw.length().to_int64()
    total_comp = total_comp +
      p_hdr.length().to_int64() +
      p_comp.length().to_int64()
  }

  let _ = PQ_ENC_DELTA_BINARY_PACKED
  let _ = PQ_ENC_DELTA_LENGTH_BYTE_ARRAY

  {
    name: s.name(),
    dtype: dt,
    num_values: n.to_int64(),
    null_count,
    min_bytes: min_sc.bind(fn(m) { encode_stat_scalar(m, dt) }),
    max_bytes: max_sc.bind(fn(m) { encode_stat_scalar(m, dt) }),
    file_offset: start_offset,
    data_page_offset: data_offset,
    dict_page_offset: dict_offset,
    uncomp_size: total_uncomp,
    comp_size: total_comp,
    encodings,
  }
}

///|
/// Serialize a `DataFrame` into spec-compliant Apache Parquet bytes (`PAR1`).
pub fn write_parquet(
  df : @col.DataFrame,
  options~ : ParquetOptions = default_parquet_options,
) -> Bytes {
  let out = Buffer()
  out.write_bytesview(pq_magic[:])
  let cols = df.columns()
  let nrows = df.height()
  let rg_size = if options.row_group_size < 1 {
    1
  } else {
    options.row_group_size
  }
  let rg_chunks : Array[(Int64, Int64, Array[EncodedChunk])] = []
  let mut off = 0
  while off < nrows {
    let slice_len = if off + rg_size < nrows { rg_size } else { nrows - off }
    let rg_df = df.slice(off, slice_len)
    let chunks : Array[EncodedChunk] = []
    let mut rg_bytes = 0L
    for s in rg_df.columns() {
      let c = encode_column_chunk(out, s, options)
      rg_bytes = rg_bytes + c.uncomp_size
      chunks.push(c)
    }
    rg_chunks.push((slice_len.to_int64(), rg_bytes, chunks))
    off = off + slice_len
  }

  let fw = ThWriter::new()
  fw.write_i32(1, 2)
  fw.write_list_header(2, T_STRUCT, 1 + cols.length())
  fw.last_ids.push(0)
  fw.write_str(4, "schema")
  fw.write_i32(5, cols.length())
  fw.end_struct()
  for s in cols {
    let (phys, ct) = pq_dtype_physical(s.dtype())
    fw.last_ids.push(0)
    fw.write_i32(1, phys)
    fw.write_i32(3, PQ_REP_OPTIONAL)
    fw.write_str(4, s.name())
    match ct {
      Some(c) => fw.write_i32(6, c)
      None => ()
    }
    fw.end_struct()
  }
  fw.write_i64(3, nrows.to_int64())
  fw.write_list_header(4, T_STRUCT, rg_chunks.length())
  for rg in rg_chunks {
    let (rg_rows, rg_bytes, chunks) = rg
    fw.last_ids.push(0)
    fw.write_list_header(1, T_STRUCT, chunks.length())
    for c in chunks {
      fw.last_ids.push(0)
      fw.write_i64(2, c.file_offset)
      fw.begin_struct(3)
      let (phys, _) = pq_dtype_physical(c.dtype)
      fw.write_i32(1, phys)
      fw.write_list_header(2, T_I32, c.encodings.length())
      for enc in c.encodings {
        fw.write_zigzag32(enc)
      }
      fw.write_list_header(3, T_BINARY, 1)
      let path_raw = @utf8.encode(c.name)
      fw.write_uvarint(path_raw.length().to_uint64())
      fw.buf.write_bytesview(path_raw[:])
      fw.write_i32(4, pq_codec_to_i32(options.compression))
      fw.write_i64(5, c.num_values)
      fw.write_i64(6, c.uncomp_size)
      fw.write_i64(7, c.comp_size)
      fw.write_i64(9, c.data_page_offset)
      match c.dict_page_offset {
        Some(doff) => fw.write_i64(11, doff)
        None => ()
      }
      fw.begin_struct(12)
      match c.max_bytes {
        Some(mb) => fw.write_binary(1, mb[:])
        None => ()
      }
      match c.min_bytes {
        Some(mb) => fw.write_binary(2, mb[:])
        None => ()
      }
      fw.write_i64(3, c.null_count)
      match c.max_bytes {
        Some(mb) => fw.write_binary(5, mb[:])
        None => ()
      }
      match c.min_bytes {
        Some(mb) => fw.write_binary(6, mb[:])
        None => ()
      }
      fw.end_struct()
      fw.end_struct()
      fw.end_struct()
    }
    fw.write_i64(2, rg_bytes)
    fw.write_i64(3, rg_rows)
    fw.end_struct()
  }
  fw.write_str(6, "moondata")
  let footer = fw.finish()
  out.write_bytesview(footer[:])
  @fixed.write_u32(
    out,
    footer.length().reinterpret_as_uint(),
    order=@fixed.Little,
  )
  out.write_bytesview(pq_magic[:])
  out.to_bytes()
}
