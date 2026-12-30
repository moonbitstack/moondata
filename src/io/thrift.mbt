///|
priv struct ThWriter {
  buf : @buffer.Buffer
  last_ids : Array[Int32]
}

///|
fn ThWriter::new() -> ThWriter {
  { buf: Buffer(), last_ids: [0], }
}

///|
fn ThWriter::write_uvarint(self : ThWriter, value : UInt64) -> Unit {
  @leb128.write(self.buf, value)
}

///|
fn ThWriter::write_zigzag32(self : ThWriter, v : Int32) -> Unit {
  let zz = (v << 1) ^ (v >> 31)
  self.write_uvarint(zz.reinterpret_as_uint().to_uint64())
}

///|
fn ThWriter::write_zigzag64(self : ThWriter, v : Int64) -> Unit {
  let zz = (v << 1) ^ (v >> 63)
  self.write_uvarint(zz.reinterpret_as_uint64())
}

///|
fn ThWriter::field_header(
  self : ThWriter,
  field_id : Int32,
  tcode : Int32,
) -> Unit {
  let top = self.last_ids.length() - 1
  let prev = self.last_ids[top]
  let delta = field_id - prev
  if delta > 0 && delta <= 15 {
    self.buf.write_byte(((delta << 4) | tcode).to_byte())
  } else {
    self.buf.write_byte(tcode.to_byte())
    self.write_zigzag32(field_id)
  }
  self.last_ids[top] = field_id
}

///|
fn ThWriter::write_i32(self : ThWriter, field_id : Int32, v : Int32) -> Unit {
  self.field_header(field_id, T_I32)
  self.write_zigzag32(v)
}

///|
fn ThWriter::write_i64(self : ThWriter, field_id : Int32, v : Int64) -> Unit {
  self.field_header(field_id, T_I64)
  self.write_zigzag64(v)
}

///|
fn ThWriter::write_binary(
  self : ThWriter,
  field_id : Int32,
  raw : BytesView,
) -> Unit {
  self.field_header(field_id, T_BINARY)
  self.write_uvarint(raw.length().to_uint64())
  self.buf.write_bytesview(raw)
}

///|
fn ThWriter::write_str(self : ThWriter, field_id : Int32, s : String) -> Unit {
  let raw = @utf8.encode(s)
  self.write_binary(field_id, raw[:])
}

///|
fn ThWriter::begin_struct(self : ThWriter, field_id : Int32) -> Unit {
  self.field_header(field_id, T_STRUCT)
  self.last_ids.push(0)
}

///|
fn ThWriter::end_struct(self : ThWriter) -> Unit {
  self.buf.write_byte(b'\x00')
  let _ = self.last_ids.pop()
}

///|
fn ThWriter::write_list_header(
  self : ThWriter,
  field_id : Int32,
  elem_type : Int32,
  count : Int32,
) -> Unit {
  self.field_header(field_id, T_LIST)
  if count <= 14 {
    self.buf.write_byte(((count << 4) | elem_type).to_byte())
  } else {
    self.buf.write_byte((0xf0 | elem_type).to_byte())
    self.write_uvarint(count.to_uint64())
  }
}

///|
fn ThWriter::finish(self : ThWriter) -> Bytes {
  self.buf.write_byte(b'\x00')
  self.buf.to_bytes()
}

///|
priv struct ThReader {
  bytes : BytesView
  mut pos : Int32
  last_ids : Array[Int32]
}

///|
fn ThReader::new(bytes : BytesView, start~ : Int32 = 0) -> ThReader {
  { bytes, pos: start, last_ids: [0], }
}

///|
fn ThReader::read_byte(self : ThReader) -> Byte raise @col.Refused {
  if self.pos >= self.bytes.length() {
    raise @col.Malformed("truncated Thrift stream")
  }
  let b = self.bytes[self.pos]
  self.pos = self.pos + 1
  b
}

///|
fn ThReader::read_uvarint(self : ThReader) -> UInt64 raise @col.Refused {
  let (v, used) = @leb128.decode(self.bytes, at=self.pos) catch {
    _ => raise @col.Malformed("invalid Thrift varint")
  }
  self.pos = self.pos + used
  v
}

///|
fn ThReader::read_zigzag32(self : ThReader) -> Int32 raise @col.Refused {
  let u = self.read_uvarint().to_uint()
  (u >> 1).reinterpret_as_int() ^ -(u & 1U).reinterpret_as_int()
}

///|
fn ThReader::read_zigzag64(self : ThReader) -> Int64 raise @col.Refused {
  let u = self.read_uvarint()
  (u >> 1).reinterpret_as_int64() ^ -(u & 1UL).reinterpret_as_int64()
}

///|
fn ThReader::read_field(self : ThReader) -> (Int32, Int32)? raise @col.Refused {
  let hdr = self.read_byte().to_int()
  if hdr == 0 {
    return None
  }
  let tcode = hdr & 0x0f
  let delta = (hdr >> 4) & 0x0f
  let top = self.last_ids.length() - 1
  let fid = if delta != 0 {
    self.last_ids[top] + delta
  } else {
    self.read_zigzag32()
  }
  self.last_ids[top] = fid
  Some((fid, tcode))
}

///|
fn ThReader::read_binary(self : ThReader) -> BytesView raise @col.Refused {
  let len = self.read_uvarint().to_int()
  if len < 0 || self.pos + len > self.bytes.length() {
    raise @col.Malformed("truncated Thrift binary field")
  }
  let view = self.bytes[self.pos:self.pos + len]
  self.pos = self.pos + len
  view
}

///|
fn ThReader::read_str(self : ThReader) -> String raise @col.Refused {
  let raw = self.read_binary()
  @utf8.decode(raw) catch {
    _ => raise @col.Malformed("invalid UTF-8 in Parquet metadata")
  }
}

///|
fn ThReader::read_list_header(
  self : ThReader,
) -> (Int32, Int32) raise @col.Refused {
  let b = self.read_byte().to_int()
  let size_nib = (b >> 4) & 0x0f
  let elem = b & 0x0f
  let count = if size_nib == 15 {
    self.read_uvarint().to_int()
  } else {
    size_nib
  }
  (elem, count)
}

///|
fn ThReader::skip_value(
  self : ThReader,
  tcode : Int32,
) -> Unit raise @col.Refused {
  match tcode {
    T_BOOL_TRUE | T_BOOL_FALSE => ()
    3 => {
      let _ = self.read_byte()
    }
    4 | T_I32 | T_I64 => {
      let _ = self.read_uvarint()
    }
    7 => {
      if self.pos + 8 > self.bytes.length() {
        raise @col.Malformed("truncated Thrift double")
      }
      self.pos = self.pos + 8
    }
    T_BINARY => {
      let _ = self.read_binary()
    }
    T_LIST | 10 => {
      let (elem, count) = self.read_list_header()
      for _ in 0..<count {
        self.skip_value(elem)
      }
    }
    11 => {
      let count = self.read_uvarint().to_int()
      if count > 0 {
        let kv = self.read_byte().to_int()
        let kt = (kv >> 4) & 0x0f
        let vt = kv & 0x0f
        for _ in 0..<count {
          self.skip_value(kt)
          self.skip_value(vt)
        }
      }
    }
    T_STRUCT => {
      self.last_ids.push(0)
      while true {
        match self.read_field() {
          None => break
          Some((_, tc)) => self.skip_value(tc)
        }
      }
      let _ = self.last_ids.pop()
    }
    _ => raise @col.Malformed("unknown Thrift compact type \{tcode}")
  }
}
