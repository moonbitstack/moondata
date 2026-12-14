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
pub fn read_json(text : StringView) -> @col.DataFrame raise @col.Refused {
  let root = @moonjson.loads(text, @moonjson.strict) catch {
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
pub fn read_ndjson(text : StringView) -> @col.DataFrame raise @col.Refused {
  let objs : Array[Map[String, Json]] = []
  for line in text.to_owned().split("\n") {
    let trimmed = line.trim().to_owned()
    if trimmed.is_empty() {
      continue
    }
    let parsed = @moonjson.loads(trimmed, @moonjson.strict) catch {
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
