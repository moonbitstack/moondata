///|
/// Page compression codec supported by the pure MoonBit Apache Parquet reader/writer.
#derive(Eq, Debug)
pub(all) enum ParquetCompression {
  Uncompressed
  Snappy
  Gzip
  Zstd
}

///|
/// Options controlling Parquet serialization.
#derive(Eq, Debug)
pub(all) struct ParquetOptions {
  compression : ParquetCompression
  row_group_size : Int32
  dictionary : Bool
}

///|
/// Create Parquet writer options with sensible defaults.
pub fn ParquetOptions::new(
  compression~ : ParquetCompression = Uncompressed,
  row_group_size~ : Int32 = 65_536,
  dictionary~ : Bool = true,
) -> ParquetOptions {
  {
    compression,
    row_group_size: if row_group_size < 1 {
      1
    } else {
      row_group_size
    },
    dictionary,
  }
}

///|
/// Default uncompressed Parquet options with dictionary encoding enabled.
pub let default_parquet_options : ParquetOptions = {
  compression: Uncompressed,
  row_group_size: 65_536,
  dictionary: true,
}

///|
/// Column chunk statistics decoded from Parquet metadata.
#derive(Eq, Debug)
pub(all) struct ParquetColumnStats {
  name : String
  dtype : @col.DType
  num_values : Int64
  null_count : Int64
  min : @col.Scalar?
  max : @col.Scalar?
  file_offset : Int64
  data_page_offset : Int64
  dictionary_page_offset : Int64?
  total_compressed_size : Int64
  total_uncompressed_size : Int64
  codec : ParquetCompression
}

///|
/// Metadata for a single Parquet row group.
#derive(Eq, Debug)
pub(all) struct ParquetRowGroupMeta {
  num_rows : Int64
  total_byte_size : Int64
  columns : Array[ParquetColumnStats]
}

///|
/// Parsed Parquet file footer metadata.
#derive(Eq, Debug)
pub(all) struct ParquetMeta {
  version : Int32
  num_rows : Int64
  schema : @col.Schema
  row_groups : Array[ParquetRowGroupMeta]
}

///|
/// Predicate pushdown filter evaluated against Parquet row-group min/max statistics.
#derive(Eq, Debug)
pub(all) enum ParquetPredicate {
  Gt(String, @col.Scalar)
  Ge(String, @col.Scalar)
  Lt(String, @col.Scalar)
  Le(String, @col.Scalar)
  Eq(String, @col.Scalar)
  And(ParquetPredicate, ParquetPredicate)
}

///|
let pq_magic : Bytes = b"PAR1"

///|
const T_BOOL_TRUE : Int32 = 1

///|
const T_BOOL_FALSE : Int32 = 2

///|
const T_I32 : Int32 = 5

///|
const T_I64 : Int32 = 6

///|
const T_BINARY : Int32 = 8

///|
const T_LIST : Int32 = 9

///|
const T_STRUCT : Int32 = 12

///|
const PQ_TYPE_BOOL : Int32 = 0

///|
const PQ_TYPE_INT32 : Int32 = 1

///|
const PQ_TYPE_INT64 : Int32 = 2

///|
const PQ_TYPE_FLOAT : Int32 = 4

///|
const PQ_TYPE_DOUBLE : Int32 = 5

///|
const PQ_TYPE_BYTE_ARRAY : Int32 = 6

///|
const PQ_REP_REQUIRED : Int32 = 0

///|
const PQ_REP_OPTIONAL : Int32 = 1

///|
const PQ_ENC_PLAIN : Int32 = 0

///|
const PQ_ENC_PLAIN_DICT : Int32 = 2

///|
const PQ_ENC_RLE : Int32 = 3

///|
const PQ_ENC_RLE_DICT : Int32 = 8

///|
const PQ_PAGE_DATA : Int32 = 0

///|
const PQ_PAGE_DICT : Int32 = 2

///|
const PQ_PAGE_DATA_V2 : Int32 = 3

///|
const PQ_CT_UTF8 : Int32 = 0

///|
const PQ_CT_DATE : Int32 = 6

///|
const PQ_CT_TS_MILLIS : Int32 = 9

///|
const PQ_CT_TS_MICROS : Int32 = 10

///|
fn pq_codec_to_i32(c : ParquetCompression) -> Int32 {
  match c {
    Uncompressed => 0
    Snappy => 1
    Gzip => 2
    Zstd => 6
  }
}

///|
fn pq_i32_to_codec(id : Int32) -> ParquetCompression raise @col.Refused {
  match id {
    0 => Uncompressed
    1 => Snappy
    2 => Gzip
    6 => Zstd
    _ => raise @col.Malformed("unsupported Parquet compression codec id \{id}")
  }
}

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

// ============================================================
// Thrift Compact Protocol Writer & Reader
// ============================================================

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
    4 | T_I32 => {
      let _ = self.read_uvarint()
    }
    T_I64 => {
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

// ============================================================
// RLE / Bit-Packed Hybrid Codec
// ============================================================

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

// ============================================================
// Scalar Stats Encoding / Decoding
// ============================================================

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
      match @fixed.read_u32(raw, at=0, order=@fixed.Little) {
        Some(u) => Some(@col.I32(u.reinterpret_as_int()))
        None => None
      }
    @col.Date =>
      match @fixed.read_u32(raw, at=0, order=@fixed.Little) {
        Some(u) => Some(@col.Date(u.reinterpret_as_int()))
        None => None
      }
    @col.Int64 =>
      match @fixed.read_u64(raw, at=0, order=@fixed.Little) {
        Some(u) => Some(@col.I64(u.reinterpret_as_int64()))
        None => None
      }
    @col.Timestamp =>
      match @fixed.read_u64(raw, at=0, order=@fixed.Little) {
        Some(u) => Some(@col.Timestamp(u.reinterpret_as_int64()))
        None => None
      }
    @col.Float32 =>
      match @fixed.read_f32(raw, at=0, order=@fixed.Little) {
        Some(f) => Some(@col.F32(f))
        None => None
      }
    @col.Float64 =>
      match @fixed.read_u64(raw, at=0, order=@fixed.Little) {
        Some(u) => Some(@col.F64(u.reinterpret_as_double()))
        None => None
      }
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
        @col.Cat(_, t) => @utf8.encode(t)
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

///|
fn write_page_header(
  page_type : Int32,
  uncomp_size : Int32,
  comp_size : Int32,
  num_values : Int32,
  encoding : Int32,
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

  // Decide whether to use dictionary encoding for strings / categoricals.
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
  } else {
    encodings.push(PQ_ENC_PLAIN)
  }

  let data_offset = out.length().to_int64()
  let p_buf = Buffer()
  // Definition levels length + bytes (max_def_level = 1).
  @fixed.write_u32(
    p_buf,
    def_bytes.length().reinterpret_as_uint(),
    order=@fixed.Little,
  )
  p_buf.write_bytesview(def_bytes[:])

  let data_encoding = if actually_dict {
    let bw = pq_bit_width(
      if dict_vals.length() <= 1 {
        1
      } else {
        dict_vals.length() - 1
      },
    )
    p_buf.write_byte(bw.to_byte())
    write_rle_u32(p_buf, dict_indices, bw)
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
        p_buf.write_byte(byte_val.to_byte())
        byte_val = 0U
        bit_idx = 0
      }
    }
    if bit_idx > 0 {
      p_buf.write_byte(byte_val.to_byte())
    }
    PQ_ENC_PLAIN
  } else {
    for sc in non_null {
      encode_plain_value(p_buf, sc, dt)
    }
    PQ_ENC_PLAIN
  }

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

  let min_bytes = match min_sc {
    Some(m) => encode_stat_scalar(m, dt)
    None => None
  }
  let max_bytes = match max_sc {
    Some(m) => encode_stat_scalar(m, dt)
    None => None
  }
  {
    name: s.name(),
    dtype: dt,
    num_values: n.to_int64(),
    null_count,
    min_bytes,
    max_bytes,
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
  // SchemaElement list: root group + leaf columns
  fw.write_list_header(2, T_STRUCT, 1 + cols.length())
  // Root SchemaElement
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

// ============================================================
// Parquet Footer & Page Decoder
// ============================================================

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
  let flen_u = @fixed.read_u32(bytes, at=len - 8, order=@fixed.Little).unwrap_or(
    0U,
  )
  let flen = flen_u.reinterpret_as_int()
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
  let min_sc = match min_raw {
    Some(b) => decode_stat_scalar(b, dt)
    None => None
  }
  let max_sc = match max_raw {
    Some(b) => decode_stat_scalar(b, dt)
    None => None
  }
  (null_count, min_sc, max_sc)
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
    Gt(col_name, val) =>
      match rg.columns.search_by(fn(c) { c.name == col_name }) {
        None => true
        Some(idx) =>
          match rg.columns[idx].max {
            Some(mx) => mx.compare(val) > 0
            None => true
          }
      }
    Ge(col_name, val) =>
      match rg.columns.search_by(fn(c) { c.name == col_name }) {
        None => true
        Some(idx) =>
          match rg.columns[idx].max {
            Some(mx) => mx.compare(val) >= 0
            None => true
          }
      }
    Lt(col_name, val) =>
      match rg.columns.search_by(fn(c) { c.name == col_name }) {
        None => true
        Some(idx) =>
          match rg.columns[idx].min {
            Some(mn) => mn.compare(val) < 0
            None => true
          }
      }
    Le(col_name, val) =>
      match rg.columns.search_by(fn(c) { c.name == col_name }) {
        None => true
        Some(idx) =>
          match rg.columns[idx].min {
            Some(mn) => mn.compare(val) <= 0
            None => true
          }
      }
    Eq(col_name, val) =>
      match rg.columns.search_by(fn(c) { c.name == col_name }) {
        None => true
        Some(idx) => {
          let ok_min = match rg.columns[idx].min {
            Some(mn) => val.compare(mn) >= 0
            None => true
          }
          let ok_max = match rg.columns[idx].max {
            Some(mx) => val.compare(mx) <= 0
            None => true
          }
          ok_min && ok_max
        }
      }
  }
}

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
