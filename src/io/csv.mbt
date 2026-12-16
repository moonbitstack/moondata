///|
#derive(Eq, Debug)
pub(all) struct CsvOptions {
  delimiter : Char
  has_header : Bool
  null_values : Array[String]
}

///|
pub fn CsvOptions::default() -> CsvOptions {
  { delimiter: ',', has_header: true, null_values: ["", "null", "NULL", "NA"], }
}

///|
/// Resolve a base `CsvOptions` against flat overrides using `@moonknob` precedence.
#callsite(autofill(loc))
pub fn CsvOptions::resolve(
  config~ : CsvOptions = CsvOptions::default(),
  delimiter? : Char,
  has_header? : Bool,
  null_values? : Array[String],
  wins~ : @moonknob.Wins = Extra,
  clash~ : @moonknob.OnClash[CsvOptions] = Ignore,
  loc~ : SourceLoc,
) -> CsvOptions {
  let names : Array[String] = []
  let pick_char = fn(name : String, base_v : Char, over : Char?) -> Char {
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
  let pick_bool = fn(name : String, base_v : Bool, over : Bool?) -> Bool {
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
  let pick_strs = fn(
    name : String,
    base_v : Array[String],
    over : Array[String]?,
  ) -> Array[String] {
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
  let merged : CsvOptions = {
    delimiter: pick_char("delimiter", config.delimiter, delimiter),
    has_header: pick_bool("has_header", config.has_header, has_header),
    null_values: pick_strs("null_values", config.null_values, null_values),
  }
  clash.settle(
    config,
    merged,
    names,
    "CsvOptions::resolve: config and arguments",
    loc~,
  )
}

///|
fn is_null_token(token : String, null_values : Array[String]) -> Bool {
  for nv in null_values {
    if token == nv {
      return true
    }
  }
  false
}

///|
fn csv_dialect(delimiter : Char) -> @mooncsv.Dialect {
  {
    ..@mooncsv.Dialect::csv(),
    delimiter: delimiter.to_int().to_byte(),
    has_header: false,
  }
}

///|
fn parse_csv_rows(
  text : StringView,
  delimiter : Char,
) -> Array[Array[String]] raise @col.Refused {
  let (_, recs) = @mooncsv.parse_string(text, dialect=csv_dialect(delimiter)) catch {
    @mooncsv.Exceeded(kind=_, limit~, got~) => raise @col.Exceeded(limit~, got~)
    err => raise @col.Malformed(Show::to_string(err))
  }
  recs.map(fn(r) { r.fields().to_owned() })
}

///|
fn try_parse_i64(s : String) -> Int64? {
  if s.is_empty() {
    return None
  }
  let mut i = 0
  let mut neg = false
  let c0 = s[0].to_int()
  if c0 == 45 {
    neg = true
    i = 1
  } else if c0 == 43 {
    i = 1
  }
  if i >= s.length() {
    return None
  }
  let mut acc = 0L
  while i < s.length() {
    let d = s[i].to_int()
    if d < 48 || d > 57 {
      return None
    }
    acc = acc * 10L + (d - 48).to_int64()
    i = i + 1
  }
  Some(if neg { -acc } else { acc })
}

///|
fn try_parse_f64(s : String) -> Double? {
  if s.is_empty() {
    return None
  }
  let mut i = 0
  let mut neg = false
  let c0 = s[0].to_int()
  if c0 == 45 {
    neg = true
    i = 1
  } else if c0 == 43 {
    i = 1
  }
  if i >= s.length() {
    return None
  }
  let mut int_part = 0.0
  let mut frac_part = 0.0
  let mut frac_scale = 1.0
  let mut seen_digit = false
  let mut seen_dot = false
  while i < s.length() {
    let ch = s[i].to_int()
    if ch >= 48 && ch <= 57 {
      seen_digit = true
      let d = (ch - 48).to_double()
      if seen_dot {
        frac_scale = frac_scale * 10.0
        frac_part = frac_part + d / frac_scale
      } else {
        int_part = int_part * 10.0 + d
      }
      i = i + 1
    } else if ch == 46 && !seen_dot {
      seen_dot = true
      i = i + 1
    } else {
      return None
    }
  }
  if !seen_digit {
    return None
  }
  let val = int_part + frac_part
  Some(if neg { -val } else { val })
}

///|
fn try_parse_bool(s : String) -> Bool? {
  if s == "true" || s == "TRUE" {
    Some(true)
  } else if s == "false" || s == "FALSE" {
    Some(false)
  } else {
    None
  }
}

///|
fn infer_series(
  name : String,
  tokens : Array[String],
  null_values : Array[String],
) -> @col.Series {
  let mut all_i64 = true
  let mut all_f64 = true
  let mut all_bool = true
  let mut has_non_null = false
  for tok in tokens {
    if is_null_token(tok, null_values) {
      continue
    }
    has_non_null = true
    if try_parse_i64(tok) is None {
      all_i64 = false
    }
    if try_parse_f64(tok) is None {
      all_f64 = false
    }
    if try_parse_bool(tok) is None {
      all_bool = false
    }
  }
  if !has_non_null {
    return @col.Series::from_str_opt(name, Array::make(tokens.length(), None))
  }
  if all_bool {
    let vals = tokens.map(fn(t) {
      if is_null_token(t, null_values) {
        None
      } else {
        try_parse_bool(t)
      }
    })
    return @col.Series::from_bool_opt(name, vals)
  }
  if all_i64 {
    let vals = tokens.map(fn(t) {
      if is_null_token(t, null_values) {
        None
      } else {
        try_parse_i64(t)
      }
    })
    return @col.Series::from_i64_opt(name, vals)
  }
  if all_f64 {
    let vals = tokens.map(fn(t) {
      if is_null_token(t, null_values) {
        None
      } else {
        try_parse_f64(t)
      }
    })
    return @col.Series::from_f64_opt(name, vals)
  }
  let vals = tokens.map(fn(t) {
    if is_null_token(t, null_values) {
      None
    } else {
      Some(t)
    }
  })
  @col.Series::from_str_opt(name, vals)
}

///|
pub fn read_csv(
  text : StringView,
  options~ : CsvOptions = CsvOptions::default(),
) -> @col.DataFrame raise @col.Refused {
  let rows = parse_csv_rows(text, options.delimiter)
  if rows.is_empty() {
    return @col.DataFrame::empty()
  }
  let width = rows[0].length()
  let headers : Array[String] = []
  let data_start = if options.has_header {
    for h in rows[0] {
      headers.push(h)
    }
    1
  } else {
    for c in 0..<width {
      headers.push("column_\{c}")
    }
    0
  }
  let cols_tokens : Array[Array[String]] = Array::makei(width, fn(_) { [] })
  for r in data_start..<rows.length() {
    let row = rows[r]
    if row.length() != width {
      raise @col.ShapeMismatch(
        "CSV row \{r} has \{row.length()} fields, expected \{width}",
      )
    }
    for c in 0..<width {
      cols_tokens[c].push(row[c])
    }
  }
  let series : Array[@col.Series] = []
  for c in 0..<width {
    series.push(infer_series(headers[c], cols_tokens[c], options.null_values))
  }
  @col.DataFrame::new(series)
}

///|
pub fn write_csv(
  df : @col.DataFrame,
  options~ : CsvOptions = CsvOptions::default(),
) -> String {
  if df.width() == 0 {
    return ""
  }
  let cols = df.columns()
  let rows : Array[Array[String]] = []
  if options.has_header {
    rows.push(df.column_names())
  }
  for r in 0..<df.height() {
    let row : Array[String] = []
    for s in cols {
      if s.is_null(r) {
        row.push("")
      } else {
        row.push(s.get(r).to_display())
      }
    }
    rows.push(row)
  }
  @mooncsv.dumps(rows[:], dialect=csv_dialect(options.delimiter)) catch {
    _ => ""
  }
}
