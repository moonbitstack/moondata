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
/// Options controlling Parquet serialization (supports v1/v2 data pages and byte-stream split).
#derive(Eq, Debug)
pub(all) struct ParquetOptions {
  compression : ParquetCompression
  row_group_size : Int32
  dictionary : Bool
  data_page_v2 : Bool
  byte_stream_split : Bool
}

///|
/// Create Parquet writer options with sensible defaults.
pub fn ParquetOptions::new(
  compression~ : ParquetCompression = Uncompressed,
  row_group_size~ : Int32 = 65_536,
  dictionary~ : Bool = true,
  data_page_v2~ : Bool = false,
  byte_stream_split~ : Bool = false,
) -> ParquetOptions {
  {
    compression,
    row_group_size: if row_group_size < 1 {
      1
    } else {
      row_group_size
    },
    dictionary,
    data_page_v2,
    byte_stream_split,
  }
}

///|
/// Default uncompressed Parquet options with dictionary encoding enabled.
pub let default_parquet_options : ParquetOptions = {
  compression: Uncompressed,
  row_group_size: 65_536,
  dictionary: true,
  data_page_v2: false,
  byte_stream_split: false,
}

///|
/// Resolve a base `ParquetOptions` against flat overrides using `@moonknob` precedence.
#callsite(autofill(loc))
pub fn ParquetOptions::resolve(
  config~ : ParquetOptions = default_parquet_options,
  compression? : ParquetCompression,
  row_group_size? : Int32,
  dictionary? : Bool,
  data_page_v2? : Bool,
  byte_stream_split? : Bool,
  wins~ : @moonknob.Wins = Extra,
  clash~ : @moonknob.OnClash[ParquetOptions] = Ignore,
  loc~ : SourceLoc,
) -> ParquetOptions {
  let names : Array[String] = []
  let pick_b = fn(name : String, base_v : Bool, over : Bool?) -> Bool {
    match over {
      Some(v) => {
        names.push(name)
        match wins {
          Extra => v
          Base => base_v
        }
      }
      None => base_v
    }
  }
  let pick_i = fn(name : String, base_v : Int32, over : Int32?) -> Int32 {
    match over {
      Some(v) => {
        names.push(name)
        match wins {
          Extra => if v < 1 { 1 } else { v }
          Base => base_v
        }
      }
      None => base_v
    }
  }
  let comp = match compression {
    Some(v) => {
      names.push("compression")
      match wins {
        Extra => v
        Base => config.compression
      }
    }
    None => config.compression
  }
  let merged : ParquetOptions = {
    compression: comp,
    row_group_size: pick_i(
      "row_group_size",
      config.row_group_size,
      row_group_size,
    ),
    dictionary: pick_b("dictionary", config.dictionary, dictionary),
    data_page_v2: pick_b("data_page_v2", config.data_page_v2, data_page_v2),
    byte_stream_split: pick_b(
      "byte_stream_split",
      config.byte_stream_split,
      byte_stream_split,
    ),
  }
  clash.settle(
    config,
    merged,
    names,
    "ParquetOptions::resolve: config and arguments",
    loc~,
  )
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
/// Page-level min/max statistics entry used for sub-row-group predicate skipping.
#derive(Eq, Debug)
pub(all) struct ParquetPageIndex {
  offset : Int64
  compressed_size : Int32
  first_row_index : Int64
  min : @col.Scalar?
  max : @col.Scalar?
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
/// Predicate pushdown filter evaluated against Parquet row-group and page min/max statistics.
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
const PQ_ENC_DELTA_BINARY_PACKED : Int32 = 5

///|
const PQ_ENC_DELTA_LENGTH_BYTE_ARRAY : Int32 = 6

///|
const PQ_ENC_RLE_DICT : Int32 = 8

///|
const PQ_ENC_BYTE_STREAM_SPLIT : Int32 = 9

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
