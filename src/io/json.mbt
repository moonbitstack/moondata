///|
/// Options controlling JSON/NDJSON reading with per-line memory budget enforcement.
#derive(Eq, Debug)
pub(all) struct JsonOptions {
  max_line_bytes : Int32
  infer_rows : Int32
}

///|
/// Default JSON/NDJSON options (4 MiB line limit).
pub let default_json_options : JsonOptions = {
  max_line_bytes: 4_194_304,
  infer_rows: 1024,
}

///|
/// Resolve a base `JsonOptions` against flat overrides using `@moonknob` precedence.
#callsite(autofill(loc))
pub fn JsonOptions::resolve(
  config~ : JsonOptions = default_json_options,
  max_line_bytes? : Int32,
  infer_rows? : Int32,
  wins~ : @moonknob.Wins = Extra,
  clash~ : @moonknob.OnClash[JsonOptions] = Ignore,
  loc~ : SourceLoc,
) -> JsonOptions {
  let names : Array[String] = []
  let next_max = match max_line_bytes {
    Some(v) => {
      names.push("max_line_bytes")
      match wins {
        Extra => if v < 1 { 1 } else { v }
        Base => config.max_line_bytes
      }
    }
    None => config.max_line_bytes
  }
  let next_infer = match infer_rows {
    Some(v) => {
      names.push("infer_rows")
      match wins {
        Extra => if v < 1 { 1 } else { v }
        Base => config.infer_rows
      }
    }
    None => config.infer_rows
  }
  let merged : JsonOptions = {
    max_line_bytes: next_max,
    infer_rows: next_infer,
  }
  clash.settle(
    config,
    merged,
    names,
    "JsonOptions::resolve: config and arguments",
    loc~,
  )
}

///|
fn json_to_scalar(j : Json) -> @col.Scalar {
  match j {
    Null => @col.Null
    True => @col.Bool(true)
    False => @col.Bool(false)
    Number(v, ..) => {
      let i = v.to_int64()
      if i.to_double() == v {
        @col.I64(i)
      } else {
        @col.F64(v)
      }
    }
    String(s) => @col.Str(s)
    other => @col.Str(@moonjson.dumps(other))
  }
}

///|
fn scalar_to_json(s : @col.Scalar) -> Json {
  match s {
    @col.Null => Json::null()
    @col.I64(v) => Json::number(v.to_double())
    @col.I32(v) => Json::number(v.to_double())
    @col.F64(v) => Json::number(v)
    @col.F32(v) => Json::number(v.to_double())
    @col.Bool(b) => Json::boolean(b)
    @col.Str(t) => Json::string(t)
    @col.Date(d) => Json::number(d.to_double())
    @col.Timestamp(t) => Json::number(t.to_double())
    @col.Binary(b) => Json::string("<bytes:\{b.length()}>")
    @col.Cat(_, label) => Json::string(label)
    @col.Vec(v) => Json::array(v.map(fn(x) { Json::number(x.to_double()) }))
  }
}

///|
fn rows_from_json_objects(
  objs : Array[Map[String, Json]],
) -> @col.DataFrame raise @col.Refused {
  if objs.is_empty() {
    return @col.DataFrame::empty()
  }
  let col_names : Array[String] = []
  let seen : Map[String, Bool] = Map([])
  for obj in objs {
    for k in obj.keys() {
      if !seen.contains(k) {
        seen[k] = true
        col_names.push(k)
      }
    }
  }
  let series : Array[@col.Series] = []
  for name in col_names {
    let scalars : Array[@col.Scalar] = []
    let mut has_str = false
    let mut has_f64 = false
    let mut has_i64 = false
    let mut has_bool = false
    for obj in objs {
      let sc = match obj.get(name) {
        Some(v) => json_to_scalar(v)
        None => @col.Null
      }
      match sc {
        @col.Str(_) => has_str = true
        @col.F64(_) => has_f64 = true
        @col.I64(_) => has_i64 = true
        @col.Bool(_) => has_bool = true
        _ => ()
      }
      scalars.push(sc)
    }
    let dt = if has_str {
      @col.DType::Str
    } else if has_f64 {
      @col.Float64
    } else if has_i64 {
      @col.Int64
    } else if has_bool {
      @col.Bool
    } else {
      @col.DType::Str
    }
    series.push(@col.Series::from_scalars(name, dt, scalars))
  }
  @col.DataFrame::new(series)
}

///|
/// Parse a JSON array of objects into a `DataFrame`.
pub fn read_json(text : StringView) -> @col.DataFrame raise @col.Refused {
  let root = @moonjson.loads(text, flavor=@moonjson.strict) catch {
    _ => raise @col.Malformed("invalid JSON")
  }
  match root {
    Array(items) => {
      let objs : Array[Map[String, Json]] = []
      for item in items {
        match item {
          Object(m) => objs.push(m)
          _ => raise @col.Malformed("expected array of JSON objects")
        }
      }
      rows_from_json_objects(objs)
    }
    _ => raise @col.Malformed("expected top-level JSON array")
  }
}

///|
/// Serialize a `DataFrame` as a JSON array of row objects.
pub fn write_json(df : @col.DataFrame) -> String {
  let cols = df.columns()
  let rows : Array[Json] = []
  for r in 0..<df.height() {
    let obj : Map[String, Json] = Map([])
    for s in cols {
      obj[s.name()] = scalar_to_json(s.get(r))
    }
    rows.push(Json::object(obj))
  }
  @moonjson.dumps(Json::array(rows))
}

///|
/// Parse newline-delimited JSON (NDJSON/JSONL) enforcing per-line `max_line_bytes`.
pub fn read_ndjson(
  text : StringView,
  options~ : JsonOptions = default_json_options,
) -> @col.DataFrame raise @col.Refused {
  let objs : Array[Map[String, Json]] = []
  for line in text.to_owned().split("\n") {
    let trimmed = line.trim().to_owned()
    if trimmed.is_empty() {
      continue
    }
    let byte_len = @utf8.encode(trimmed).length()
    if byte_len > options.max_line_bytes {
      raise @col.Exceeded(limit=options.max_line_bytes, got=byte_len)
    }
    let parsed = @moonjson.loads(trimmed, flavor=@moonjson.strict) catch {
      _ => raise @col.Malformed("invalid NDJSON line")
    }
    match parsed {
      Object(m) => objs.push(m)
      _ => raise @col.Malformed("expected JSON object on NDJSON line")
    }
  }
  rows_from_json_objects(objs)
}

///|
/// Serialize a `DataFrame` as newline-delimited JSON (NDJSON/JSONL).
pub fn write_ndjson(df : @col.DataFrame) -> String {
  let cols = df.columns()
  let sb = StringBuilder()
  for r in 0..<df.height() {
    let obj : Map[String, Json] = Map([])
    for s in cols {
      obj[s.name()] = scalar_to_json(s.get(r))
    }
    sb..write_string(@moonjson.dumps(Json::object(obj))).write_char('\n')
  }
  sb.to_string()
}

///|
/// Lazily scan NDJSON/JSONL from a 64-bit `&@slice.ByteSource` into bounded-row chunks.
pub fn scan_ndjson(
  source : &@slice.ByteSource,
  chunk_rows~ : Int32 = 4096,
  options~ : JsonOptions = default_json_options,
) -> StreamFrame {
  let cs = if chunk_rows < 1 { 1 } else { chunk_rows }
  let pull = fn() -> Array[@col.DataFrame] raise @col.Refused {
    let total = source.length()
    if total <= 0L {
      return []
    }
    let step = 65_536
    let line_buf = Buffer()
    let objs : Array[Map[String, Json]] = []
    let chunks : Array[@col.DataFrame] = []
    let flush = fn() -> Unit raise @col.Refused {
      if !objs.is_empty() {
        chunks.push(rows_from_json_objects(objs))
        objs.clear()
      }
    }
    let consume_line = fn() -> Unit raise @col.Refused {
      if line_buf.length() == 0 {
        return
      }
      let raw = line_buf.to_bytes()
      line_buf.reset()
      let text = @utf8.decode(raw[:]) catch {
        _ => raise @col.Malformed("invalid UTF-8 in NDJSON stream")
      }
      let trimmed = text.trim().to_owned()
      if trimmed.is_empty() {
        return
      }
      let parsed = @moonjson.loads(trimmed, flavor=@moonjson.strict) catch {
        _ => raise @col.Malformed("invalid NDJSON line")
      }
      match parsed {
        Object(m) => {
          objs.push(m)
          if objs.length() >= cs {
            flush()
          }
        }
        _ => raise @col.Malformed("expected JSON object on NDJSON line")
      }
    }
    let mut off = 0L
    while off < total {
      let rem = total - off
      let take = if rem < step.to_int64() { rem.to_int() } else { step }
      let piece = @slice.read_bytes_at(source, off, take) catch {
        err => raise @col.Broken("scan_ndjson read failed: \{err}")
      }
      for i = 0; i < piece.length(); i = i + 1 {
        let b = piece[i]
        if b == b'\n' {
          consume_line()
        } else {
          if line_buf.length() >= options.max_line_bytes {
            raise @col.Exceeded(
              limit=options.max_line_bytes,
              got=line_buf.length() + 1,
            )
          }
          line_buf.write_byte(b)
        }
      }
      off = off + take.to_int64()
    }
    consume_line()
    flush()
    chunks
  }
  { pull_chunks: pull, ops: [], }
}
