///|
fn decode_plain_values(
  data : BytesView,
  pos_start : Int32,
  count : Int32,
  dt : @col.DType,
) -> (Array[@col.Scalar], Int32) raise @col.Refused {
  let out : Array[@col.Scalar] = Array(capacity=count)
  let mut pos = pos_start
  match dt {
    @col.Bool => {
      for i = 0; i < count; i = i + 1 {
        let bidx = pos + i / 8
        let boff = i % 8
        if bidx >= data.length() {
          raise @col.Malformed("truncated Parquet bool page")
        }
        out.push(@col.Bool(((data[bidx].to_int() >> boff) & 1) != 0))
      }
      pos = pos + (count + 7) / 8
    }
    @col.Int32 =>
      for _ in 0..<count {
        match @fixed.read_u32(data, at=pos, order=@fixed.Little) {
          Some(u) => out.push(@col.I32(u.reinterpret_as_int()))
          None => raise @col.Malformed("truncated Parquet INT32 page")
        }
        pos = pos + 4
      }
    @col.Date =>
      for _ in 0..<count {
        match @fixed.read_u32(data, at=pos, order=@fixed.Little) {
          Some(u) => out.push(@col.Date(u.reinterpret_as_int()))
          None => raise @col.Malformed("truncated Parquet DATE page")
        }
        pos = pos + 4
      }
    @col.Int64 =>
      for _ in 0..<count {
        match @fixed.read_u64(data, at=pos, order=@fixed.Little) {
          Some(u) => out.push(@col.I64(u.reinterpret_as_int64()))
          None => raise @col.Malformed("truncated Parquet INT64 page")
        }
        pos = pos + 8
      }
    @col.Timestamp =>
      for _ in 0..<count {
        match @fixed.read_u64(data, at=pos, order=@fixed.Little) {
          Some(u) => out.push(@col.Timestamp(u.reinterpret_as_int64()))
          None => raise @col.Malformed("truncated Parquet TIMESTAMP page")
        }
        pos = pos + 8
      }
    @col.Float32 =>
      for _ in 0..<count {
        match @fixed.read_f32(data, at=pos, order=@fixed.Little) {
          Some(f) => out.push(@col.F32(f))
          None => raise @col.Malformed("truncated Parquet FLOAT page")
        }
        pos = pos + 4
      }
    @col.Float64 =>
      for _ in 0..<count {
        match @fixed.read_u64(data, at=pos, order=@fixed.Little) {
          Some(u) => out.push(@col.F64(u.reinterpret_as_double()))
          None => raise @col.Malformed("truncated Parquet DOUBLE page")
        }
        pos = pos + 8
      }
    @col.Str | @col.Categorical =>
      for _ in 0..<count {
        let len = @fixed.read_u32(data, at=pos, order=@fixed.Little)
          .unwrap_or(0U)
          .reinterpret_as_int()
        pos = pos + 4
        if len < 0 || pos + len > data.length() {
          raise @col.Malformed("truncated Parquet BYTE_ARRAY string")
        }
        let t = @utf8.decode(data[pos:pos + len]) catch {
          _ => raise @col.Malformed("invalid UTF-8 in Parquet string column")
        }
        out.push(@col.Str(t))
        pos = pos + len
      }
    @col.Binary | @col.FixedList(_) =>
      for _ in 0..<count {
        let len = @fixed.read_u32(data, at=pos, order=@fixed.Little)
          .unwrap_or(0U)
          .reinterpret_as_int()
        pos = pos + 4
        if len < 0 || pos + len > data.length() {
          raise @col.Malformed("truncated Parquet BYTE_ARRAY binary")
        }
        out.push(@col.Binary(data[pos:pos + len].to_owned()))
        pos = pos + len
      }
  }
  (out, pos)
}

///|
fn decode_col_chunk_series(
  chunk_bytes : BytesView,
  meta : ParquetColumnStats,
  nullable : Bool,
  expected_rows : Int32,
  limit : Int32,
) -> @col.Series raise @col.Refused {
  let mut pos = 0
  let mut dict : Array[@col.Scalar]? = None
  let out : Array[@col.Scalar] = Array(capacity=expected_rows)
  while out.length() < expected_rows && pos < chunk_bytes.length() {
    let hr = ThReader::new(chunk_bytes, start=pos)
    let mut page_type = 0
    let mut uncomp_size = 0
    let mut comp_size = 0
    let mut num_vals = 0
    let mut encoding = PQ_ENC_PLAIN
    let mut def_len_v2 = 0
    while true {
      match hr.read_field() {
        None => break
        Some((1, T_I32)) => page_type = hr.read_zigzag32()
        Some((2, T_I32)) => uncomp_size = hr.read_zigzag32()
        Some((3, T_I32)) => comp_size = hr.read_zigzag32()
        Some((5, T_STRUCT)) => {
          hr.last_ids.push(0)
          while true {
            match hr.read_field() {
              None => break
              Some((1, T_I32)) => num_vals = hr.read_zigzag32()
              Some((2, T_I32)) => encoding = hr.read_zigzag32()
              Some((_, tc)) => hr.skip_value(tc)
            }
          }
          let _ = hr.last_ids.pop()
        }
        Some((7, T_STRUCT)) => {
          hr.last_ids.push(0)
          while true {
            match hr.read_field() {
              None => break
              Some((1, T_I32)) => num_vals = hr.read_zigzag32()
              Some((2, T_I32)) => encoding = hr.read_zigzag32()
              Some((_, tc)) => hr.skip_value(tc)
            }
          }
          let _ = hr.last_ids.pop()
        }
        Some((8, T_STRUCT)) => {
          hr.last_ids.push(0)
          while true {
            match hr.read_field() {
              None => break
              Some((1, T_I32)) => num_vals = hr.read_zigzag32()
              Some((4, T_I32)) => encoding = hr.read_zigzag32()
              Some((5, T_I32)) => def_len_v2 = hr.read_zigzag32()
              Some((_, tc)) => hr.skip_value(tc)
            }
          }
          let _ = hr.last_ids.pop()
        }
        Some((_, tc)) => hr.skip_value(tc)
      }
    }
    pos = hr.pos
    if comp_size < 0 || pos + comp_size > chunk_bytes.length() {
      raise @col.Malformed("truncated Parquet page payload")
    }
    let payload_comp = chunk_bytes[pos:pos + comp_size]
    pos = pos + comp_size
    if page_type == PQ_PAGE_DICT {
      let raw = pq_decompress(payload_comp, meta.codec, uncomp_size, limit)
      let (vals, _) = decode_plain_values(raw[:], 0, num_vals, meta.dtype)
      dict = Some(vals)
    } else if page_type == PQ_PAGE_DATA || page_type == PQ_PAGE_DATA_V2 {
      let raw = if page_type == PQ_PAGE_DATA_V2 {
        let levels = payload_comp[0:def_len_v2].to_owned()
        let body = pq_decompress(
          payload_comp[def_len_v2:comp_size],
          meta.codec,
          uncomp_size - def_len_v2,
          limit,
        )
        let comb = Buffer()
        comb.write_bytesview(levels[:])
        comb.write_bytesview(body[:])
        comb.to_bytes()
      } else {
        pq_decompress(payload_comp, meta.codec, uncomp_size, limit)
      }
      let rv = raw[:]
      let mut vp = 0
      let def_levels : Array[Int32] = if nullable {
        if page_type == PQ_PAGE_DATA_V2 {
          let dl = read_rle_u32(rv, 0, def_len_v2, 1, num_vals)
          vp = def_len_v2
          dl
        } else {
          let dl_len = @fixed.read_u32(rv, at=0, order=@fixed.Little)
            .unwrap_or(0U)
            .reinterpret_as_int()
          vp = 4
          if vp + dl_len > rv.length() {
            raise @col.Malformed("truncated Parquet definition levels")
          }
          let dl = read_rle_u32(rv, vp, vp + dl_len, 1, num_vals)
          vp = vp + dl_len
          dl
        }
      } else {
        Array::make(num_vals, 1)
      }
      let mut non_null_count = 0
      for d in def_levels {
        if d > 0 {
          non_null_count = non_null_count + 1
        }
      }
      let decoded_vals : Array[@col.Scalar] = if encoding == PQ_ENC_RLE_DICT ||
        encoding == PQ_ENC_PLAIN_DICT {
        match dict {
          None => raise @col.Malformed("Parquet dictionary page missing")
          Some(dtable) =>
            if non_null_count == 0 {
              []
            } else {
              if vp >= rv.length() {
                raise @col.Malformed("truncated Parquet dictionary bit width")
              }
              let bw = rv[vp].to_int()
              vp = vp + 1
              let idxs = read_rle_u32(rv, vp, rv.length(), bw, non_null_count)
              let res : Array[@col.Scalar] = Array(capacity=non_null_count)
              for idx in idxs {
                if idx < 0 || idx >= dtable.length() {
                  raise @col.Malformed("Parquet dictionary index out of bounds")
                }
                res.push(dtable[idx])
              }
              res
            }
        }
      } else if encoding == PQ_ENC_BYTE_STREAM_SPLIT {
        let width = match meta.dtype {
          @col.Float32 | @col.Int32 | @col.Date => 4
          @col.Float64 | @col.Int64 | @col.Timestamp => 8
          _ => 0
        }
        if width == 0 {
          let (vals, _) = decode_plain_values(
            rv,
            vp,
            non_null_count,
            meta.dtype,
          )
          vals
        } else {
          let restored = decode_byte_stream_split(
            rv[vp:vp + non_null_count * width],
            non_null_count,
            width,
          )
          let (vals, _) = decode_plain_values(
            restored[:],
            0,
            non_null_count,
            meta.dtype,
          )
          vals
        }
      } else if encoding == PQ_ENC_DELTA_BINARY_PACKED {
        let ints = decode_delta_binary_packed(rv, at=vp)
        ints.map(fn(x) {
          if meta.dtype == @col.Int32 {
            @col.I32(x.to_int())
          } else {
            @col.I64(x)
          }
        })
      } else {
        let (vals, _) = decode_plain_values(rv, vp, non_null_count, meta.dtype)
        vals
      }
      let mut vi = 0
      for d in def_levels {
        if out.length() >= expected_rows {
          break
        }
        if d == 0 {
          out.push(@col.Null)
        } else {
          out.push(decoded_vals[vi])
          vi = vi + 1
        }
      }
    }
  }
  @col.Series::from_scalars(meta.name, meta.dtype, out)
}

///|
fn read_parquet_row_group_from_bytes(
  bytes : BytesView,
  meta : ParquetMeta,
  rg_index : Int32,
  columns : Array[String]?,
  limit : Int32,
) -> @col.DataFrame raise @col.Refused {
  let rg = meta.row_groups[rg_index]
  let selected : Array[Int32] = []
  match columns {
    None =>
      for i = 0; i < meta.schema.fields.length(); i = i + 1 {
        selected.push(i)
      }
    Some(names) =>
      for name in names {
        match meta.schema.fields.search_by(fn(f) { f.name == name }) {
          Some(i) => selected.push(i)
          None => raise @col.MissingColumn(name)
        }
      }
  }
  let out_cols : Array[@col.Series] = []
  for ci in selected {
    let field = meta.schema.fields[ci]
    let cm = rg.columns[ci]
    let start = match cm.dictionary_page_offset {
      Some(doff) =>
        if doff < cm.data_page_offset {
          doff
        } else {
          cm.data_page_offset
        }
      None => cm.data_page_offset
    }
    let start_i = start.to_int()
    let end_i = start_i + cm.total_compressed_size.to_int()
    if start_i < 0 || end_i > bytes.length() {
      raise @col.Malformed("Parquet column chunk offset out of bounds")
    }
    out_cols.push(
      decode_col_chunk_series(
        bytes[start_i:end_i],
        cm,
        field.nullable,
        rg.num_rows.to_int(),
        limit,
      ),
    )
  }
  @col.DataFrame::new(out_cols)
}

///|
/// Decode Apache Parquet bytes (`PAR1`) into a `DataFrame` with optional column
/// projection and row-group statistics predicate pruning.
pub fn read_parquet(
  bytes : BytesView,
  columns? : Array[String],
  predicate? : ParquetPredicate,
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame raise @col.Refused {
  let meta = read_parquet_meta(bytes)
  if meta.schema.fields.is_empty() {
    return @col.DataFrame::empty()
  }
  let target_cols = match columns {
    None => meta.schema.fields.map(fn(f) { f.name })
    Some(names) => names
  }
  let empty_cols : Array[@col.Series] = []
  for name in target_cols {
    match meta.schema.fields.search_by(fn(f) { f.name == name }) {
      Some(i) =>
        empty_cols.push(
          @col.Series::from_scalars(name, meta.schema.fields[i].dtype, []),
        )
      None => raise @col.MissingColumn(name)
    }
  }
  let mut acc = @col.DataFrame::new(empty_cols)
  for rgi = 0; rgi < meta.row_groups.length(); rgi = rgi + 1 {
    let rg = meta.row_groups[rgi]
    let keep = match predicate {
      None => true
      Some(p) => rg_may_match(rg, p)
    }
    if !keep {
      continue
    }
    let chunk_df = read_parquet_row_group_from_bytes(
      bytes, meta, rgi, columns, limit,
    )
    acc = acc.vstack(chunk_df)
  }
  acc
}
