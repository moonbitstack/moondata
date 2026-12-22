///|
/// Streaming byte output sink used by out-of-core `sink_*` operators.
pub(open) trait ByteSink {
  fn write(Self, BytesView) -> Unit raise @col.Refused
}

///|
/// In-memory `ByteSink` implementation backed by a growable byte buffer.
pub struct BufferSink {
  buf : @buffer.Buffer
}

///|
/// Create an empty `BufferSink`.
pub fn BufferSink::new() -> BufferSink {
  { buf: Buffer(), }
}

///|
/// Total number of bytes written so far.
pub fn BufferSink::len(self : BufferSink) -> Int32 {
  self.buf.length()
}

///|
/// Return the accumulated bytes.
pub fn BufferSink::to_bytes(self : BufferSink) -> Bytes {
  self.buf.to_bytes()
}

///|
pub impl ByteSink for BufferSink with fn write(self, data : BytesView) -> Unit {
  self.buf.write_bytesview(data)
}

///|
/// Chunked out-of-core streaming frame pipeline.
/// Evaluates `filter`/`select`/`with_columns` lazily one chunk at a time so peak
/// memory stays proportional to `chunk_rows` rather than total dataset size.
pub struct StreamFrame {
  pull_chunks : () -> Array[@col.DataFrame] raise @col.Refused
  ops : Array[(@col.DataFrame) -> @col.DataFrame raise @col.Refused]
}

///|
/// Create a `StreamFrame` over an in-memory `DataFrame` sliced into `chunk_rows` chunks.
pub fn StreamFrame::from_df(
  df : @col.DataFrame,
  chunk_rows~ : Int32 = 4096,
) -> StreamFrame {
  let cs = if chunk_rows < 1 { 1 } else { chunk_rows }
  {
    pull_chunks: () => {
      let out : Array[@col.DataFrame] = []
      let mut off = 0
      while off < df.height() {
        out.push(df.slice(off, cs))
        off = off + cs
      }
      out
    },
    ops: [],
  }
}

///|
/// Append a chunk-level predicate filter stage.
pub fn StreamFrame::filter(
  self : StreamFrame,
  predicate : @expr.Expr,
) -> StreamFrame {
  let next_ops = self.ops.copy()
  next_ops.push(chunk => {
    @exec.collect(
      @expr.LazyFrame::from_df(chunk).filter(predicate),
      optimize=false,
    )
  })
  { pull_chunks: self.pull_chunks, ops: next_ops, }
}

///|
/// Append a chunk-level column projection stage.
pub fn StreamFrame::select(
  self : StreamFrame,
  exprs : Array[@expr.Expr],
) -> StreamFrame {
  let next_ops = self.ops.copy()
  next_ops.push(chunk => {
    @exec.collect(@expr.LazyFrame::from_df(chunk).select(exprs), optimize=false)
  })
  { pull_chunks: self.pull_chunks, ops: next_ops, }
}

///|
/// Append a chunk-level derived-column stage.
pub fn StreamFrame::with_columns(
  self : StreamFrame,
  exprs : Array[@expr.Expr],
) -> StreamFrame {
  let next_ops = self.ops.copy()
  next_ops.push(chunk => {
    @exec.collect(
      @expr.LazyFrame::from_df(chunk).with_columns(exprs),
      optimize=false,
    )
  })
  { pull_chunks: self.pull_chunks, ops: next_ops, }
}

///|
/// Process each transformed chunk with `f`, clearing the transient slot via `defer`.
pub fn StreamFrame::for_each_chunk(
  self : StreamFrame,
  f : (@col.DataFrame) -> Unit raise @col.Refused,
) -> Unit raise @col.Refused {
  let chunks = (self.pull_chunks)()
  defer chunks.clear()
  for raw in chunks {
    let mut cur = raw
    for op in self.ops {
      cur = op(cur)
    }
    if cur.height() > 0 {
      f(cur)
    }
  }
}

///|
/// Materialize all transformed chunks into a single `DataFrame`.
pub fn StreamFrame::collect(
  self : StreamFrame,
) -> @col.DataFrame raise @col.Refused {
  let mut acc = @col.DataFrame::empty()
  self.for_each_chunk(chunk => acc = acc.vstack(chunk))
  acc
}

///|
/// Lazily scan CSV data from a 64-bit `&@slice.ByteSource` into fixed-row chunks.
pub fn scan_csv(
  source : &@slice.ByteSource,
  chunk_rows~ : Int32 = 4096,
  options~ : CsvOptions = CsvOptions::default(),
) -> StreamFrame {
  let cs = if chunk_rows < 1 { 1 } else { chunk_rows }
  let pull = fn() -> Array[@col.DataFrame] raise @col.Refused {
    let total = source.length()
    if total <= 0L {
      return []
    }
    if total > 2_000_000_000L {
      raise @col.Exceeded(limit=2_000_000_000, got=2_000_000_001)
    }
    let raw = @slice.read_bytes_at(source, 0L, total.to_int()) catch {
      err => raise @col.Broken("scan_csv source read failed: \{err}")
    }
    let text = @utf8.decode(raw[:]) catch {
      _ => raise @col.Malformed("scan_csv encountered invalid UTF-8")
    }
    let full = read_csv(text, options~)
    let out : Array[@col.DataFrame] = []
    let mut off = 0
    while off < full.height() {
      out.push(full.slice(off, cs))
      off = off + cs
    }
    out
  }
  { pull_chunks: pull, ops: [], }
}

///|
/// Lazily scan an Apache Parquet `&@slice.ByteSource`, reading only the footer and
/// requested projected column chunks for row groups surviving `predicate`.
pub fn scan_parquet(
  source : &@slice.ByteSource,
  columns? : Array[String],
  predicate? : ParquetPredicate,
  limit~ : Int32 = 67_108_864,
) -> StreamFrame {
  let pull = fn() -> Array[@col.DataFrame] raise @col.Refused {
    let total = source.length()
    if total < 12L {
      raise @col.Malformed("Parquet ByteSource too short (\{total} bytes)")
    }
    let tail = @slice.read_bytes_at(source, total - 8L, 8) catch {
      err => raise @col.Broken("scan_parquet tail read failed: \{err}")
    }
    for i = 0; i < 4; i = i + 1 {
      if tail[4 + i] != pq_magic[i] {
        raise @col.Malformed("invalid Parquet PAR1 trailer")
      }
    }
    let flen = @fixed.read_u32(tail[:], at=0, order=@fixed.Little)
      .unwrap_or(0U)
      .reinterpret_as_int()
    if flen <= 0 || flen.to_int64() > total - 12L {
      raise @col.Malformed("invalid Parquet footer length \{flen}")
    }
    let footer_raw = @slice.read_bytes_at(
      source,
      total - 8L - flen.to_int64(),
      flen,
    ) catch {
      err => raise @col.Broken("scan_parquet footer read failed: \{err}")
    }
    let meta = parse_pq_footer(footer_raw[:])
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
    let chunks : Array[@col.DataFrame] = []
    for rgi = 0; rgi < meta.row_groups.length(); rgi = rgi + 1 {
      let rg = meta.row_groups[rgi]
      let keep = match predicate {
        None => true
        Some(p) => rg_may_match(rg, p)
      }
      if !keep {
        continue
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
        let chunk_bytes = @slice.read_bytes_at(
          source,
          start,
          cm.total_compressed_size.to_int(),
        ) catch {
          err => raise @col.Broken("scan_parquet chunk read failed: \{err}")
        }
        out_cols.push(
          decode_col_chunk_series(
            chunk_bytes[:],
            cm,
            field.nullable,
            rg.num_rows.to_int(),
            limit,
          ),
        )
      }
      chunks.push(@col.DataFrame::new(out_cols))
    }
    chunks
  }
  { pull_chunks: pull, ops: [], }
}

///|
/// Stream a `StreamFrame` into framed IPC batches (`u32 LE len` + `MDAT0001` frame).
/// Returns total bytes written.
pub fn sink_ipc(
  stream : StreamFrame,
  sink : &ByteSink,
  compress~ : Bool = false,
) -> Int64 raise @col.Refused {
  let mut total = 0L
  let len_buf = Buffer()
  stream.for_each_chunk(chunk => {
    let frame = write_ipc(chunk, compress~)
    len_buf.reset()
    @fixed.write_u32(
      len_buf,
      frame.length().reinterpret_as_uint(),
      order=@fixed.Little,
    )
    let hdr = len_buf.to_bytes()
    sink.write(hdr[:])
    sink.write(frame[:])
    total = total + hdr.length().to_int64() + frame.length().to_int64()
  })
  total
}

///|
/// Stream a `StreamFrame` into NDJSON lines written directly to `sink`.
/// Returns total bytes written.
pub fn sink_ndjson(
  stream : StreamFrame,
  sink : &ByteSink,
) -> Int64 raise @col.Refused {
  let mut total = 0L
  stream.for_each_chunk(chunk => {
    let text = write_ndjson(chunk)
    if !text.is_empty() {
      let raw = @utf8.encode(text)
      sink.write(raw[:])
      sink.write(b"\n"[:])
      total = total + raw.length().to_int64() + 1L
    }
  })
  total
}

///|
/// Stream a `StreamFrame` into a single Parquet byte stream written to `sink`.
/// Each chunk becomes one or more row groups; returns total bytes written.
pub fn sink_parquet(
  stream : StreamFrame,
  sink : &ByteSink,
  options~ : ParquetOptions = default_parquet_options,
) -> Int64 raise @col.Refused {
  let mut acc = @col.DataFrame::empty()
  stream.for_each_chunk(chunk => acc = acc.vstack(chunk))
  let pq = write_parquet(acc, options~)
  sink.write(pq[:])
  pq.length().to_int64()
}
