///|
/// 64-byte alignment helper required by the Apache Arrow columnar IPC specification.
pub fn align64(n : Int32) -> Int32 {
  if n <= 0 {
    0
  } else {
    (n + 63) & -64
  }
}

///|
/// Arrow IPC continuation marker (`0xFFFFFFFF`).
const ARROW_CONT : UInt32 = 0xFFFF_FFFFU

///|
/// Options controlling Apache Arrow IPC Stream/File encoding.
#derive(Eq, Debug)
pub(all) struct ArrowOptions {
  compress : Bool
  alignment : Int32
}

///|
/// Default Arrow IPC options (uncompressed, 64-byte aligned).
pub let default_arrow_options : ArrowOptions = {
  compress: false,
  alignment: 64,
}

///|
/// Resolve a base `ArrowOptions` against flat overrides using `@moonknob` precedence.
#callsite(autofill(loc))
pub fn ArrowOptions::resolve(
  config~ : ArrowOptions = default_arrow_options,
  compress? : Bool,
  alignment? : Int32,
  wins~ : @moonknob.Wins = Extra,
  clash~ : @moonknob.OnClash[ArrowOptions] = Ignore,
  loc~ : SourceLoc,
) -> ArrowOptions {
  let names : Array[String] = []
  let next_compress = match compress {
    Some(v) => {
      names.push("compress")
      match wins {
        Extra => v
        Base => config.compress
      }
    }
    None => config.compress
  }
  let next_align = match alignment {
    Some(v) => {
      names.push("alignment")
      match wins {
        Extra => if v < 8 { 8 } else { align64(v) }
        Base => config.alignment
      }
    }
    None => config.alignment
  }
  let merged : ArrowOptions = {
    compress: next_compress,
    alignment: next_align,
  }
  clash.settle(
    config,
    merged,
    names,
    "ArrowOptions::resolve: config and arguments",
    loc~,
  )
}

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
    @col.Int32 => b'\x07'
    @col.Float32 => b'\x08'
    @col.Categorical => b'\x09'
    @col.FixedList(_) => b'\x0a'
  }
}

///|
fn tag_to_dtype(tag : Byte, dim : Int32) -> @col.DType raise @col.Refused {
  match tag {
    b'\x00' => @col.Int64
    b'\x01' => @col.Float64
    b'\x02' => @col.Bool
    b'\x03' => @col.Str
    b'\x04' => @col.Date
    b'\x05' => @col.Timestamp
    b'\x06' => @col.Binary
    b'\x07' => @col.Int32
    b'\x08' => @col.Float32
    b'\x09' => @col.Categorical
    b'\x0a' => @col.FixedList(dim)
    _ => raise @col.Malformed("unknown Arrow IPC dtype tag")
  }
}

///|
fn write_pad64(buf : @buffer.Buffer) -> Unit {
  let rem = buf.length() % 64
  if rem != 0 {
    for _ in 0..<(64 - rem) {
      buf.write_byte(b'\x00')
    }
  }
}

///|
fn write_arrow_message(
  out : @buffer.Buffer,
  msg_type : Byte,
  meta : BytesView,
  body : BytesView,
) -> Unit {
  @fixed.write_u32(out, ARROW_CONT, order=@fixed.Little)
  let raw_meta_len = 1 + meta.length()
  let pad_meta_len = align64(raw_meta_len)
  @fixed.write_u32(out, pad_meta_len.reinterpret_as_uint(), order=@fixed.Little)
  out.write_byte(msg_type)
  out.write_bytesview(meta)
  for _ in raw_meta_len..<pad_meta_len {
    out.write_byte(b'\x00')
  }
  out.write_bytesview(body)
  write_pad64(out)
}

///|
fn encode_arrow_schema(df : @col.DataFrame) -> Bytes {
  let buf = Buffer()
  let cols = df.columns()
  @fixed.write_u32(
    buf,
    cols.length().reinterpret_as_uint(),
    order=@fixed.Little,
  )
  for s in cols {
    let nb = @utf8.encode(s.name())
    @fixed.write_u32(
      buf,
      nb.length().reinterpret_as_uint(),
      order=@fixed.Little,
    )
    buf.write_bytesview(nb[:])
    buf.write_byte(dtype_to_tag(s.dtype()))
    let dim = match s.dtype() {
      @col.FixedList(d) => d
      _ => 0
    }
    @fixed.write_u32(buf, dim.reinterpret_as_uint(), order=@fixed.Little)
  }
  buf.to_bytes()
}

///|
/// Serialize a `DataFrame` into a 64-byte aligned Apache Arrow IPC Stream (`0xFFFFFFFF` framing).
pub fn write_arrow_stream(
  df : @col.DataFrame,
  compress~ : Bool = false,
) -> Bytes {
  let out = Buffer()
  let schema_meta = encode_arrow_schema(df)
  write_arrow_message(out, b'\x01', schema_meta[:], b""[:])
  let (batch_meta, batch_body) = encode_arrow_body(df, compress)
  write_arrow_message(out, b'\x03', batch_meta[:], batch_body[:])
  // EOS marker: continuation + zero metadata length.
  @fixed.write_u32(out, ARROW_CONT, order=@fixed.Little)
  @fixed.write_u32(out, 0U, order=@fixed.Little)
  out.to_bytes()
}

///|
/// Deserialize a 64-byte aligned Apache Arrow IPC Stream into a `DataFrame`.
pub fn read_arrow_stream(
  bytes : BytesView,
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame raise @col.Refused {
  let mut pos = 0
  let schema : Array[(String, @col.DType)] = []
  let mut acc : @col.DataFrame? = None
  while pos + 8 <= bytes.length() {
    let cont = @fixed.read_u32(bytes, at=pos, order=@fixed.Little).unwrap_or(0U)
    if cont != ARROW_CONT {
      raise @col.Malformed("invalid Arrow IPC continuation marker")
    }
    let meta_len = @fixed.read_u32(bytes, at=pos + 4, order=@fixed.Little)
      .unwrap_or(0U)
      .reinterpret_as_int()
    pos = pos + 8
    if meta_len == 0 {
      break
    }
    if meta_len < 0 || pos + meta_len > bytes.length() {
      raise @col.Malformed("truncated Arrow IPC message metadata")
    }
    let msg_type = bytes[pos]
    let meta = bytes[pos + 1:pos + meta_len]
    pos = pos + meta_len
    if msg_type == b'\x01' {
      let ncols = @fixed.read_u32(meta, at=0, order=@fixed.Little)
        .unwrap_or(0U)
        .reinterpret_as_int()
      let mut mp = 4
      for _ in 0..<ncols {
        let nlen = @fixed.read_u32(meta, at=mp, order=@fixed.Little)
          .unwrap_or(0U)
          .reinterpret_as_int()
        mp = mp + 4
        if mp + nlen + 5 > meta.length() {
          raise @col.Malformed("truncated Arrow schema field")
        }
        let name = @utf8.decode(meta[mp:mp + nlen]) catch {
          _ => raise @col.Malformed("invalid UTF-8 in Arrow schema")
        }
        mp = mp + nlen
        let tag = meta[mp]
        mp = mp + 1
        let dim = @fixed.read_u32(meta, at=mp, order=@fixed.Little)
          .unwrap_or(0U)
          .reinterpret_as_int()
        mp = mp + 4
        schema.push((name, tag_to_dtype(tag, dim)))
      }
      pos = align64(pos)
    } else if msg_type == b'\x03' {
      if meta.length() < 9 {
        raise @col.Malformed("truncated Arrow RecordBatch header")
      }
      let row_count = @fixed.read_u32(meta, at=0, order=@fixed.Little)
        .unwrap_or(0U)
        .reinterpret_as_int()
      let body_len = @fixed.read_u32(meta, at=4, order=@fixed.Little)
        .unwrap_or(0U)
        .reinterpret_as_int()
      let is_comp = meta[8] != b'\x00'
      if body_len < 0 || pos + body_len > bytes.length() {
        raise @col.Malformed("truncated Arrow RecordBatch body")
      }
      let body_view = bytes[pos:pos + body_len]
      pos = align64(pos + body_len)
      let raw_body : Bytes = if is_comp {
        @zstd.unzstd(body_view, limit~) catch {
          @moonzip.Exceeded(limit~) =>
            raise @col.Exceeded(limit~, got=limit + 1)
          _ => raise @col.Malformed("Arrow Zstd decompression failed")
        }
      } else {
        if body_view.length() > limit {
          raise @col.Exceeded(limit~, got=body_view.length())
        }
        body_view.to_owned()
      }
      let batch = decode_arrow_body(schema, row_count, raw_body[:])
      acc = match acc {
        None => Some(batch)
        Some(prev) => Some(prev.vstack(batch))
      }
    } else {
      raise @col.Malformed("unsupported Arrow IPC message type")
    }
  }
  match acc {
    Some(df) => df
    None => @col.DataFrame::empty()
  }
}

///|
/// Serialize a `DataFrame` into 64-byte aligned Apache Arrow IPC Stream bytes.
pub fn write_ipc(df : @col.DataFrame, compress~ : Bool = false) -> Bytes {
  write_arrow_stream(df, compress~)
}

///|
/// Deserialize 64-byte aligned Apache Arrow IPC Stream bytes enforcing `limit`.
pub fn read_ipc(
  bytes : BytesView,
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame raise @col.Refused {
  read_arrow_stream(bytes, limit~)
}
