///|
let arrow_file_magic : Bytes = b"ARROW1"

///|
/// Serialize a `DataFrame` into an Apache Arrow IPC File / Feather v2 container (`ARROW1`).
pub fn write_feather(
  df : @col.DataFrame,
  options~ : ArrowOptions = default_arrow_options,
) -> Bytes {
  let out = Buffer()
  // Header magic + 2 padding bytes (8-byte aligned).
  out.write_bytesview(arrow_file_magic[:])
  out.write_byte(b'\x00')
  out.write_byte(b'\x00')
  let stream = write_arrow_stream(df, compress=options.compress)
  out.write_bytesview(stream[:])
  // Footer length (i32 LE) + trailing ARROW1 magic.
  @fixed.write_u32(
    out,
    stream.length().reinterpret_as_uint(),
    order=@fixed.Little,
  )
  out.write_bytesview(arrow_file_magic[:])
  out.to_bytes()
}

///|
/// Deserialize an Apache Arrow IPC File / Feather v2 container (`ARROW1`).
pub fn read_feather(
  bytes : BytesView,
  limit~ : Int32 = 67_108_864,
) -> @col.DataFrame raise @col.Refused {
  let len = bytes.length()
  if len < 18 {
    raise @col.Malformed("Feather/Arrow file too short (\{len} bytes)")
  }
  for i = 0; i < 6; i = i + 1 {
    if bytes[i] != arrow_file_magic[i] ||
      bytes[len - 6 + i] != arrow_file_magic[i] {
      raise @col.Malformed("invalid ARROW1 magic in Feather file")
    }
  }
  let stream_len = @fixed.read_u32(bytes, at=len - 10, order=@fixed.Little)
    .unwrap_or(0U)
    .reinterpret_as_int()
  if stream_len < 0 || stream_len > len - 18 {
    raise @col.Malformed("invalid Feather stream length \{stream_len}")
  }
  read_arrow_stream(bytes[8:8 + stream_len], limit~)
}
