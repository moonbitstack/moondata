///|
fn encode_arrow_body(df : @col.DataFrame, compress : Bool) -> (Bytes, Bytes) {
  let body = Buffer()
  let cols = df.columns()
  let n = df.height()
  for s in cols {
    write_pad64(body)
    // Bit-packed validity bitmap padded to 64-byte boundary.
    let bm_len = (n + 7) / 8
    for bi = 0; bi < bm_len; bi = bi + 1 {
      let mut byte_val = 0U
      for bit = 0; bit < 8; bit = bit + 1 {
        let row = bi * 8 + bit
        if row < n && !s.is_null(row) {
          byte_val = byte_val | (1U << bit)
        }
      }
      body.write_byte(byte_val.to_byte())
    }
    write_pad64(body)
    match s.dtype() {
      @col.Int64 | @col.Timestamp =>
        for r = 0; r < n; r = r + 1 {
          @fixed.write_u64(
            body,
            s.get(r).as_i64().unwrap_or(0L).reinterpret_as_uint64(),
            order=@fixed.Little,
          )
        }
      @col.Float64 =>
        for r = 0; r < n; r = r + 1 {
          @fixed.write_u64(
            body,
            s.get(r).as_f64().unwrap_or(0.0).reinterpret_as_uint64(),
            order=@fixed.Little,
          )
        }
      @col.Bool =>
        for r = 0; r < n; r = r + 1 {
          body.write_byte(
            if s.get(r).as_bool().unwrap_or(false) {
              b'\x01'
            } else {
              b'\x00'
            },
          )
        }
      @col.Date =>
        for r = 0; r < n; r = r + 1 {
          let d = match s.get(r) {
            @col.Date(v) => v.reinterpret_as_uint()
            _ => 0U
          }
          @fixed.write_u32(body, d, order=@fixed.Little)
        }
      @col.Int32 =>
        for r = 0; r < n; r = r + 1 {
          let v = match s.get(r) {
            @col.I32(x) => x.reinterpret_as_uint()
            _ => 0U
          }
          @fixed.write_u32(body, v, order=@fixed.Little)
        }
      @col.Float32 =>
        for r = 0; r < n; r = r + 1 {
          let v = match s.get(r) {
            @col.F32(x) => x
            _ => 0.0F
          }
          @fixed.write_f32(body, v, order=@fixed.Little)
        }
      @col.Str | @col.Categorical =>
        for r = 0; r < n; r = r + 1 {
          let raw = @utf8.encode(
            match s.get(r) {
              @col.Str(t) | @col.Cat(_, t) => t
              _ => ""
            },
          )
          @fixed.write_u32(
            body,
            raw.length().reinterpret_as_uint(),
            order=@fixed.Little,
          )
          body.write_bytesview(raw[:])
        }
      @col.Binary =>
        for r = 0; r < n; r = r + 1 {
          let raw = match s.get(r) {
            @col.Binary(b) => b
            _ => b""
          }
          @fixed.write_u32(
            body,
            raw.length().reinterpret_as_uint(),
            order=@fixed.Little,
          )
          body.write_bytesview(raw[:])
        }
      @col.FixedList(dim) =>
        for r = 0; r < n; r = r + 1 {
          let vec = match s.get(r) {
            @col.Vec(v) => v
            _ => Array::make(dim, 0.0F)
          }
          for j = 0; j < dim; j = j + 1 {
            let f = if j < vec.length() { vec[j] } else { 0.0F }
            @fixed.write_f32(body, f, order=@fixed.Little)
          }
        }
    }
  }
  write_pad64(body)
  let raw_body = body.to_bytes()
  let payload = if compress { @zstd.zstd(raw_body[:]) } else { raw_body }
  let hdr = Buffer()
  @fixed.write_u32(hdr, n.reinterpret_as_uint(), order=@fixed.Little)
  @fixed.write_u32(
    hdr,
    payload.length().reinterpret_as_uint(),
    order=@fixed.Little,
  )
  hdr.write_byte(if compress { b'\x01' } else { b'\x00' })
  (hdr.to_bytes(), payload)
}

///|
fn decode_arrow_body(
  schema : Array[(String, @col.DType)],
  row_count : Int32,
  view : BytesView,
) -> @col.DataFrame raise @col.Refused {
  if schema.is_empty() {
    return @col.DataFrame::empty()
  }
  let mut pos = 0
  let series : Array[@col.Series] = []
  for item in schema {
    let (name, dt) = item
    pos = align64(pos)
    let bm_len = (row_count + 7) / 8
    if pos + bm_len > view.length() {
      raise @col.Malformed("truncated Arrow validity bitmap")
    }
    let valid : Array[Bool] = Array::make(row_count, false)
    for r = 0; r < row_count; r = r + 1 {
      let b = view[pos + r / 8].to_int()
      valid[r] = ((b >> (r % 8)) & 1) != 0
    }
    pos = align64(pos + bm_len)
    let scalars : Array[@col.Scalar] = Array(capacity=row_count)
    match dt {
      @col.Int64 | @col.Timestamp =>
        for r = 0; r < row_count; r = r + 1 {
          let u = @fixed.read_u64(view, at=pos, order=@fixed.Little)
          match u {
            Some(v) => {
              pos = pos + 8
              scalars.push(
                if valid[r] {
                  if dt == @col.Timestamp {
                    @col.Timestamp(v.reinterpret_as_int64())
                  } else {
                    @col.I64(v.reinterpret_as_int64())
                  }
                } else {
                  @col.Null
                },
              )
            }
            None => raise @col.Malformed("truncated Arrow i64 buffer")
          }
        }
      @col.Float64 =>
        for r = 0; r < row_count; r = r + 1 {
          match @fixed.read_u64(view, at=pos, order=@fixed.Little) {
            Some(v) => {
              pos = pos + 8
              scalars.push(
                if valid[r] {
                  @col.F64(v.reinterpret_as_double())
                } else {
                  @col.Null
                },
              )
            }
            None => raise @col.Malformed("truncated Arrow f64 buffer")
          }
        }
      @col.Bool => {
        if pos + row_count > view.length() {
          raise @col.Malformed("truncated Arrow bool buffer")
        }
        for r = 0; r < row_count; r = r + 1 {
          scalars.push(
            if valid[r] {
              @col.Bool(view[pos + r] != b'\x00')
            } else {
              @col.Null
            },
          )
        }
        pos = pos + row_count
      }
      @col.Date | @col.Int32 =>
        for r = 0; r < row_count; r = r + 1 {
          match @fixed.read_u32(view, at=pos, order=@fixed.Little) {
            Some(v) => {
              pos = pos + 4
              scalars.push(
                if valid[r] {
                  if dt == @col.Date {
                    @col.Date(v.reinterpret_as_int())
                  } else {
                    @col.I32(v.reinterpret_as_int())
                  }
                } else {
                  @col.Null
                },
              )
            }
            None => raise @col.Malformed("truncated Arrow i32 buffer")
          }
        }
      @col.Float32 =>
        for r = 0; r < row_count; r = r + 1 {
          match @fixed.read_f32(view, at=pos, order=@fixed.Little) {
            Some(f) => {
              pos = pos + 4
              scalars.push(if valid[r] { @col.F32(f) } else { @col.Null })
            }
            None => raise @col.Malformed("truncated Arrow f32 buffer")
          }
        }
      @col.Str | @col.Categorical =>
        for r = 0; r < row_count; r = r + 1 {
          let slen = @fixed.read_u32(view, at=pos, order=@fixed.Little)
            .unwrap_or(0U)
            .reinterpret_as_int()
          pos = pos + 4
          if slen < 0 || pos + slen > view.length() {
            raise @col.Malformed("truncated Arrow string element")
          }
          let s = @utf8.decode(view[pos:pos + slen]) catch {
            _ => raise @col.Malformed("invalid UTF-8 in Arrow string")
          }
          pos = pos + slen
          scalars.push(if valid[r] { @col.Str(s) } else { @col.Null })
        }
      @col.Binary =>
        for r = 0; r < row_count; r = r + 1 {
          let blen = @fixed.read_u32(view, at=pos, order=@fixed.Little)
            .unwrap_or(0U)
            .reinterpret_as_int()
          pos = pos + 4
          if blen < 0 || pos + blen > view.length() {
            raise @col.Malformed("truncated Arrow binary element")
          }
          let b = view[pos:pos + blen].to_owned()
          pos = pos + blen
          scalars.push(if valid[r] { @col.Binary(b) } else { @col.Null })
        }
      @col.FixedList(dim) =>
        for r = 0; r < row_count; r = r + 1 {
          let vec : Array[Float] = Array(capacity=dim)
          for _ in 0..<dim {
            match @fixed.read_f32(view, at=pos, order=@fixed.Little) {
              Some(f) => {
                pos = pos + 4
                vec.push(f)
              }
              None => raise @col.Malformed("truncated Arrow fixed_list")
            }
          }
          scalars.push(if valid[r] { @col.Vec(vec) } else { @col.Null })
        }
    }
    series.push(@col.Series::from_scalars(name, dt, scalars))
  }
  @col.DataFrame::new(series)
}
