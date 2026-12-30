///|
fn pq_bit_width(max_val : Int32) -> Int32 {
  let mut w = 0
  let mut v = max_val
  while v > 0 {
    w = w + 1
    v = v >> 1
  }
  w
}

///|
fn write_rle_u32(
  buf : @buffer.Buffer,
  values : Array[Int32],
  bit_width : Int32,
) -> Unit {
  if values.is_empty() {
    return
  }
  let byte_width = (bit_width + 7) / 8
  let mut i = 0
  while i < values.length() {
    let v = values[i]
    let mut run = 1
    while i + run < values.length() && values[i + run] == v && run < 0x3fff_ffff {
      run = run + 1
    }
    @leb128.write(buf, (run << 1).to_uint64())
    for b = 0; b < byte_width; b = b + 1 {
      buf.write_byte(((v >> (b * 8)) & 0xff).to_byte())
    }
    i = i + run
  }
}

///|
fn read_rle_u32(
  bytes : BytesView,
  start : Int32,
  end : Int32,
  bit_width : Int32,
  count : Int32,
) -> Array[Int32] raise @col.Refused {
  let out : Array[Int32] = Array(capacity=count)
  if bit_width == 0 {
    for _ in 0..<count {
      out.push(0)
    }
    return out
  }
  let byte_width = (bit_width + 7) / 8
  let mask = if bit_width >= 31 { 0x7fff_ffff } else { (1 << bit_width) - 1 }
  let mut pos = start
  while out.length() < count && pos < end {
    let (hdr_u64, used) = @leb128.decode(bytes[0:end], at=pos) catch {
      _ => raise @col.Malformed("invalid Parquet RLE header")
    }
    pos = pos + used
    let hdr = hdr_u64.to_int()
    if (hdr & 1) == 0 {
      let run_len = hdr >> 1
      let mut val = 0
      for b = 0; b < byte_width; b = b + 1 {
        if pos >= end {
          raise @col.Malformed("truncated Parquet RLE value")
        }
        val = val | (bytes[pos].to_int() << (b * 8))
        pos = pos + 1
      }
      for _ in 0..<run_len {
        if out.length() < count {
          out.push(val & mask)
        }
      }
    } else {
      let num_groups = hdr >> 1
      let total_vals = num_groups * 8
      let total_bytes = num_groups * bit_width
      if pos + total_bytes > end {
        raise @col.Malformed("truncated Parquet bit-packed run")
      }
      let mut bit_off = 0
      for _ in 0..<total_vals {
        let mut val = 0
        for k = 0; k < bit_width; k = k + 1 {
          let bidx = pos + (bit_off + k) / 8
          let boff = (bit_off + k) % 8
          let bit = (bytes[bidx].to_int() >> boff) & 1
          val = val | (bit << k)
        }
        bit_off = bit_off + bit_width
        if out.length() < count {
          out.push(val)
        }
      }
      pos = pos + total_bytes
    }
  }
  if out.length() < count {
    raise @col.Malformed("Parquet RLE decoded fewer values than expected")
  }
  out
}

///|
/// Encode fixed-width (`4` or `8` byte) values using Parquet v2 `BYTE_STREAM_SPLIT`.
pub fn encode_byte_stream_split(raw : BytesView, width : Int32) -> Bytes {
  if width <= 0 || raw.is_empty() {
    return raw.to_owned()
  }
  let n = raw.length() / width
  let out = FixedArray::make(n * width, b'\x00')
  for i = 0; i < n; i = i + 1 {
    for b = 0; b < width; b = b + 1 {
      out[b * n + i] = raw[i * width + b]
    }
  }
  Bytes::from_array(out[:])
}

///|
/// Decode Parquet v2 `BYTE_STREAM_SPLIT` back into interleaved little-endian elements.
pub fn decode_byte_stream_split(
  raw : BytesView,
  count : Int32,
  width : Int32,
) -> Bytes raise @col.Refused {
  if raw.length() < count * width {
    raise @col.Malformed("truncated BYTE_STREAM_SPLIT buffer")
  }
  let out = FixedArray::make(count * width, b'\x00')
  for i = 0; i < count; i = i + 1 {
    for b = 0; b < width; b = b + 1 {
      out[i * width + b] = raw[b * count + i]
    }
  }
  Bytes::from_array(out[:])
}

///|
/// Encode signed 64-bit integers using simplified Parquet `DELTA_BINARY_PACKED` (single block).
pub fn encode_delta_binary_packed(values : Array[Int64]) -> Bytes {
  let buf = Buffer()
  let n = values.length()
  @leb128.write(buf, 128UL) // block size
  @leb128.write(buf, 4UL) // miniblocks per block
  @leb128.write(buf, n.to_uint64())
  if n == 0 {
    @leb128.write(buf, 0UL)
    return buf.to_bytes()
  }
  let first = values[0]
  let zz0 = (first << 1) ^ (first >> 63)
  @leb128.write(buf, zz0.reinterpret_as_uint64())
  if n > 1 {
    let mut min_d = values[1] - values[0]
    let deltas : Array[Int64] = Array(capacity=n - 1)
    for i = 1; i < n; i = i + 1 {
      let d = values[i] - values[i - 1]
      if d < min_d {
        min_d = d
      }
      deltas.push(d)
    }
    let zz_min = (min_d << 1) ^ (min_d >> 63)
    @leb128.write(buf, zz_min.reinterpret_as_uint64())
    for d in deltas {
      @leb128.write(buf, (d - min_d).reinterpret_as_uint64())
    }
  }
  buf.to_bytes()
}

///|
/// Decode `DELTA_BINARY_PACKED` integers emitted by `encode_delta_binary_packed`.
pub fn decode_delta_binary_packed(
  bytes : BytesView,
  at~ : Int32 = 0,
) -> Array[Int64] raise @col.Refused {
  let mut pos = at
  let (_, u1) = @leb128.decode(bytes, at=pos) catch {
    _ => raise @col.Malformed("invalid delta block size")
  }
  pos = pos + u1
  let (_, u2) = @leb128.decode(bytes, at=pos) catch {
    _ => raise @col.Malformed("invalid delta miniblock count")
  }
  pos = pos + u2
  let (total_u, u3) = @leb128.decode(bytes, at=pos) catch {
    _ => raise @col.Malformed("invalid delta total count")
  }
  pos = pos + u3
  let n = total_u.to_int()
  let (first_zz, u4) = @leb128.decode(bytes, at=pos) catch {
    _ => raise @col.Malformed("invalid delta first value")
  }
  pos = pos + u4
  if n == 0 {
    return []
  }
  let mut cur = (first_zz >> 1).reinterpret_as_int64() ^
    -(first_zz & 1UL).reinterpret_as_int64()
  let out : Array[Int64] = Array(capacity=n)
  out.push(cur)
  if n > 1 {
    let (min_zz, u5) = @leb128.decode(bytes, at=pos) catch {
      _ => raise @col.Malformed("invalid delta min value")
    }
    pos = pos + u5
    let min_d = (min_zz >> 1).reinterpret_as_int64() ^
      -(min_zz & 1UL).reinterpret_as_int64()
    for _ in 1..<n {
      let (rel, used) = @leb128.decode(bytes, at=pos) catch {
        _ => raise @col.Malformed("truncated delta stream")
      }
      pos = pos + used
      cur = cur + min_d + rel.reinterpret_as_int64()
      out.push(cur)
    }
  }
  out
}

///|
fn encode_stat_scalar(sc : @col.Scalar, dt : @col.DType) -> Bytes? {
  let buf = Buffer()
  match (dt, sc) {
    (@col.Int32, @col.I32(v)) | (@col.Date, @col.Date(v)) => {
      @fixed.write_u32(buf, v.reinterpret_as_uint(), order=@fixed.Little)
      Some(buf.to_bytes())
    }
    (@col.Int64, @col.I64(v)) | (@col.Timestamp, @col.Timestamp(v)) => {
      @fixed.write_u64(buf, v.reinterpret_as_uint64(), order=@fixed.Little)
      Some(buf.to_bytes())
    }
    (@col.Float32, @col.F32(v)) => {
      @fixed.write_f32(buf, v, order=@fixed.Little)
      Some(buf.to_bytes())
    }
    (@col.Float64, @col.F64(v)) => {
      @fixed.write_u64(buf, v.reinterpret_as_uint64(), order=@fixed.Little)
      Some(buf.to_bytes())
    }
    (@col.Bool, @col.Bool(b)) => {
      buf.write_byte(if b { b'\x01' } else { b'\x00' })
      Some(buf.to_bytes())
    }
    (@col.Str, @col.Str(t)) => Some(@utf8.encode(t))
    (@col.Categorical, @col.Cat(_, t)) => Some(@utf8.encode(t))
    (@col.Binary, @col.Binary(b)) => Some(b)
    _ => None
  }
}

///|
fn decode_stat_scalar(raw : BytesView, dt : @col.DType) -> @col.Scalar? {
  match dt {
    @col.Int32 =>
      @fixed.read_u32(raw, at=0, order=@fixed.Little).map(fn(u) {
        @col.I32(u.reinterpret_as_int())
      })
    @col.Date =>
      @fixed.read_u32(raw, at=0, order=@fixed.Little).map(fn(u) {
        @col.Date(u.reinterpret_as_int())
      })
    @col.Int64 =>
      @fixed.read_u64(raw, at=0, order=@fixed.Little).map(fn(u) {
        @col.I64(u.reinterpret_as_int64())
      })
    @col.Timestamp =>
      @fixed.read_u64(raw, at=0, order=@fixed.Little).map(fn(u) {
        @col.Timestamp(u.reinterpret_as_int64())
      })
    @col.Float32 =>
      @fixed.read_f32(raw, at=0, order=@fixed.Little).map(fn(f) { @col.F32(f) })
    @col.Float64 =>
      @fixed.read_u64(raw, at=0, order=@fixed.Little).map(fn(u) {
        @col.F64(u.reinterpret_as_double())
      })
    @col.Bool =>
      if raw.length() >= 1 {
        Some(@col.Bool(raw[0] != b'\x00'))
      } else {
        None
      }
    @col.Str => {
      let s = @utf8.decode(raw) catch { _ => return None }
      Some(@col.Str(s))
    }
    @col.Binary => Some(@col.Binary(raw.to_owned()))
    _ => None
  }
}

///|
fn encode_plain_value(
  buf : @buffer.Buffer,
  sc : @col.Scalar,
  dt : @col.DType,
) -> Unit {
  match dt {
    @col.Int32 => {
      let v = match sc {
        @col.I32(x) => x
        _ => 0
      }
      @fixed.write_u32(buf, v.reinterpret_as_uint(), order=@fixed.Little)
    }
    @col.Date => {
      let v = match sc {
        @col.Date(x) => x
        _ => 0
      }
      @fixed.write_u32(buf, v.reinterpret_as_uint(), order=@fixed.Little)
    }
    @col.Int64 => {
      let v = match sc {
        @col.I64(x) => x
        _ => 0L
      }
      @fixed.write_u64(buf, v.reinterpret_as_uint64(), order=@fixed.Little)
    }
    @col.Timestamp => {
      let v = match sc {
        @col.Timestamp(x) => x
        _ => 0L
      }
      @fixed.write_u64(buf, v.reinterpret_as_uint64(), order=@fixed.Little)
    }
    @col.Float32 => {
      let v = match sc {
        @col.F32(x) => x
        _ => 0.0F
      }
      @fixed.write_f32(buf, v, order=@fixed.Little)
    }
    @col.Float64 => {
      let v = match sc {
        @col.F64(x) => x
        _ => 0.0
      }
      @fixed.write_u64(buf, v.reinterpret_as_uint64(), order=@fixed.Little)
    }
    @col.Str => {
      let raw = match sc {
        @col.Str(t) => @utf8.encode(t)
        _ => b""
      }
      @fixed.write_u32(
        buf,
        raw.length().reinterpret_as_uint(),
        order=@fixed.Little,
      )
      buf.write_bytesview(raw[:])
    }
    @col.Categorical => {
      let raw = match sc {
        @col.Cat(_, t) | @col.Str(t) => @utf8.encode(t)
        _ => b""
      }
      @fixed.write_u32(
        buf,
        raw.length().reinterpret_as_uint(),
        order=@fixed.Little,
      )
      buf.write_bytesview(raw[:])
    }
    @col.Binary => {
      let raw = match sc {
        @col.Binary(b) => b
        _ => b""
      }
      @fixed.write_u32(
        buf,
        raw.length().reinterpret_as_uint(),
        order=@fixed.Little,
      )
      buf.write_bytesview(raw[:])
    }
    @col.FixedList(dim) => {
      let vec = match sc {
        @col.Vec(v) => v
        _ => Array::make(dim, 0.0F)
      }
      @fixed.write_u32(
        buf,
        (dim * 4).reinterpret_as_uint(),
        order=@fixed.Little,
      )
      for j = 0; j < dim; j = j + 1 {
        let f = if j < vec.length() { vec[j] } else { 0.0F }
        @fixed.write_f32(buf, f, order=@fixed.Little)
      }
    }
    @col.Bool => ()
  }
}
