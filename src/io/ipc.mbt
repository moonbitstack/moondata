///|
let ipc_magic : Bytes = b"MDAT0001"

///|
fn dtype_to_tag(dt : @col.DType) -> Byte {
  match dt {
    @col.Int64 => b'\x00'
    @col.Float64 => b'\x01'
    @col.Bool => b'\x02'
    @col.Str => b'\x03'
    @col.Date => b'\x04'
    @col.Timestamp => b'\x05'
    @col.Binary => b'\x06'
  }
}

///|
fn tag_to_dtype(tag : Byte) -> @col.DType raise @col.Refused {
  match tag {
    b'\x00' => @col.Int64
    b'\x01' => @col.Float64
    b'\x02' => @col.Bool
    b'\x03' => @col.Str
    b'\x04' => @col.Date
    b'\x05' => @col.Timestamp
    b'\x06' => @col.Binary
    _ => raise @col.Malformed("unknown IPC dtype tag")
  }
}

///|
fn write_u32_le(buf : @buffer.Buffer, v : UInt32) -> Unit {
  for i in 0..<4 {
    buf.write_byte(((v >> (i * 8)) & 0xffU).to_byte())
  }
}

///|
fn write_u64_le(buf : @buffer.Buffer, v : UInt64) -> Unit {
  for i in 0..<8 {
    buf.write_byte(((v >> (i * 8)) & 0xffUL).to_byte())
  }
}

///|
fn read_u32_le(
  bytes : BytesView,
  at : Int32,
) -> (UInt32, Int32) raise @col.Refused {
  if at + 4 > bytes.length() {
    raise @col.Malformed("truncated u32 in IPC")
  }
  let mut v = 0U
  for i in 0..<4 {
    v = v | (bytes[at + i].to_uint() << (i * 8))
  }
  (v, at + 4)
}

///|
fn read_u64_le(
  bytes : BytesView,
  at : Int32,
) -> (UInt64, Int32) raise @col.Refused {
  if at + 8 > bytes.length() {
    raise @col.Malformed("truncated u64 in IPC")
  }
  let mut v = 0UL
  for i in 0..<8 {
    v = v | (bytes[at + i].to_uint64() << (i * 8))
  }
  (v, at + 8)
}

///|
fn read_varint_i32(
  bytes : BytesView,
  at : Int32,
) -> (Int32, Int32) raise @col.Refused {
  let (v, used) = @leb128.decode(bytes, at~) catch {
    @leb128.Exceeded(limit~, got~) => raise @col.Exceeded(limit~, got~)
    _ => raise @col.Malformed("invalid varint in IPC")
  }
  (v.to_int(), at + used)
}

///|
fn encode_body(df : @col.DataFrame) -> Bytes {
  let buf = Buffer()
  let cols = df.columns()
  @leb128.write(buf, cols.length().to_uint64())
  @leb128.write(buf, df.height().to_uint64())
  for s in cols {
    let name_bytes = @utf8.encode(s.name())
    @leb128.write(buf, name_bytes.length().to_uint64())
    buf.write_bytesview(name_bytes[:])
    buf.write_byte(dtype_to_tag(s.dtype()))
    // Bit-packed validity bitmap.
    let n = s.len()
    let bm_len = (n + 7) / 8
    for bi in 0..<bm_len {
      let mut byte_val = 0U
      for bit in 0..<8 {
        let row = bi * 8 + bit
        if row < n && !s.is_null(row) {
          byte_val = byte_val | (1U << bit)
        }
      }
      buf.write_byte(byte_val.to_byte())
    }
    match s.dtype() {
      @col.Int64 | @col.Timestamp =>
        for r in 0..<n {
          let v = s.get(r).as_i64().unwrap_or(0L).reinterpret_as_uint64()
          write_u64_le(buf, v)
        }
      @col.Float64 =>
        for r in 0..<n {
          let v = s.get(r).as_f64().unwrap_or(0.0).reinterpret_as_uint64()
          write_u64_le(buf, v)
        }
      @col.Bool =>
        for r in 0..<n {
          let b = s.get(r).as_bool().unwrap_or(false)
          buf.write_byte(if b { b'\x01' } else { b'\x00' })
        }
      @col.Date =>
        for r in 0..<n {
          let d = match s.get(r) {
            @col.Date(v) => v.reinterpret_as_uint()
            _ => 0U
          }
          write_u32_le(buf, d)
        }
      @col.Str =>
        for r in 0..<n {
          let raw = match s.get(r) {
            @col.Str(t) => @utf8.encode(t)
            _ => b""
          }
          @leb128.write(buf, raw.length().to_uint64())
          buf.write_bytesview(raw[:])
        }
      @col.Binary =>
        for r in 0..<n {
          let raw = match s.get(r) {
            @col.Binary(b) => b
            _ => b""
          }
          @leb128.write(buf, raw.length().to_uint64())
          buf.write_bytesview(raw[:])
        }
    }
  }
  buf.to_bytes()
}

///|
/// Serialize a `DataFrame` into columnar binary IPC (`MDAT0001`), optionally Zstd-compressed.
pub fn write_ipc(df : @col.DataFrame, compress~ : Bool = false) -> Bytes {
  let body = encode_body(df)
  let out = Buffer()
  out.write_bytesview(ipc_magic[:])
  if compress {
    out.write_byte(b'\x01')
    out.write_bytesview(@zstd.zstd(body)[:])
  } else {
    out.write_byte(b'\x00')
    out.write_bytesview(body[:])
  }
  out.to_bytes()
}

///|
/// Deserialize columnar binary IPC (`MDAT0001`), enforcing `limit` against decompression bombs.
pub fn read_ipc(
  bytes : BytesView,
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame raise @col.Refused {
  if bytes.length() < 9 {
    raise @col.Malformed("IPC payload too short")
  }
  for i in 0..<8 {
    if bytes[i] != ipc_magic[i] {
      raise @col.Malformed("invalid IPC magic header")
    }
  }
  let flags = bytes[8]
  let payload_view = bytes[9:bytes.length()]
  let raw_body : Bytes = if (flags.to_int() & 1) != 0 {
    @zstd.unzstd(payload_view, limit~) catch {
      @moonzip.TooBig(limit~) => raise @col.Exceeded(limit~, got=limit + 1)
      _ => raise @col.Malformed("zstd decompression failed")
    }
  } else {
    if payload_view.length() > limit {
      raise @col.Exceeded(limit~, got=payload_view.length())
    }
    payload_view.to_owned()
  }
  let view = raw_body[:]
  let (col_count, p1) = read_varint_i32(view, 0)
  let (row_count, init_pos) = read_varint_i32(view, p1)
  let mut pos = init_pos
  if col_count == 0 {
    return @col.DataFrame::empty()
  }
  let bm_len = (row_count + 7) / 8
  let series : Array[@col.Series] = []
  for _ in 0..<col_count {
    let (name_len, p_name) = read_varint_i32(view, pos)
    if p_name + name_len > view.length() {
      raise @col.Malformed("truncated column name in IPC")
    }
    let name = @utf8.decode(view[p_name:p_name + name_len]) catch {
      _ => raise @col.Malformed("invalid UTF-8 column name in IPC")
    }
    pos = p_name + name_len
    if pos >= view.length() {
      raise @col.Malformed("truncated dtype in IPC")
    }
    let dt = tag_to_dtype(view[pos])
    pos = pos + 1
    if pos + bm_len > view.length() {
      raise @col.Malformed("truncated validity bitmap in IPC")
    }
    let valid : Array[Bool] = Array::make(row_count, false)
    for r in 0..<row_count {
      let b = view[pos + r / 8].to_int()
      valid[r] = ((b >> (r % 8)) & 1) != 0
    }
    pos = pos + bm_len
    let scalars : Array[@col.Scalar] = []
    match dt {
      @col.Int64 =>
        for r in 0..<row_count {
          let (u, next) = read_u64_le(view, pos)
          pos = next
          scalars.push(
            if valid[r] {
              @col.I64(u.reinterpret_as_int64())
            } else {
              @col.Null
            },
          )
        }
      @col.Timestamp =>
        for r in 0..<row_count {
          let (u, next) = read_u64_le(view, pos)
          pos = next
          scalars.push(
            if valid[r] {
              @col.Timestamp(u.reinterpret_as_int64())
            } else {
              @col.Null
            },
          )
        }
      @col.Float64 =>
        for r in 0..<row_count {
          let (u, next) = read_u64_le(view, pos)
          pos = next
          scalars.push(
            if valid[r] {
              @col.F64(u.reinterpret_as_double())
            } else {
              @col.Null
            },
          )
        }
      @col.Bool => {
        if pos + row_count > view.length() {
          raise @col.Malformed("truncated bool column in IPC")
        }
        for r in 0..<row_count {
          let b = view[pos + r] != b'\x00'
          scalars.push(if valid[r] { @col.Bool(b) } else { @col.Null })
        }
        pos = pos + row_count
      }
      @col.Date =>
        for r in 0..<row_count {
          let (u, next) = read_u32_le(view, pos)
          pos = next
          scalars.push(
            if valid[r] {
              @col.Date(u.reinterpret_as_int())
            } else {
              @col.Null
            },
          )
        }
      @col.Str =>
        for r in 0..<row_count {
          let (slen, next) = read_varint_i32(view, pos)
          if next + slen > view.length() {
            raise @col.Malformed("truncated string in IPC")
          }
          let s = @utf8.decode(view[next:next + slen]) catch {
            _ => raise @col.Malformed("invalid UTF-8 string in IPC")
          }
          pos = next + slen
          scalars.push(if valid[r] { @col.Str(s) } else { @col.Null })
        }
      @col.Binary =>
        for r in 0..<row_count {
          let (blen, next) = read_varint_i32(view, pos)
          if next + blen > view.length() {
            raise @col.Malformed("truncated binary in IPC")
          }
          let b = view[next:next + blen].to_owned()
          pos = next + blen
          scalars.push(if valid[r] { @col.Binary(b) } else { @col.Null })
        }
    }
    series.push(@col.Series::from_scalars(name, dt, scalars))
  }
  @col.DataFrame::new(series)
}
