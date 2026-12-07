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
fn is_null_token(token : String, null_values : Array[String]) -> Bool {
  for nv in null_values {
    if token == nv {
      return true
    }
  }
  false
}

///|
fn parse_csv_rows(
  text : StringView,
  delimiter : Char,
) -> Array[Array[String]] raise @col.Refused {
  let rows : Array[Array[String]] = []
  let mut row : Array[String] = []
  let field = StringBuilder()
  let mut in_quotes = false
  let mut field_started = false
  let chars = text.to_owned()
  let len = chars.length()
  let mut i = 0
  while i < len {
    let ch = chars[i].to_int().unsafe_to_char()
    if in_quotes {
      if ch == '"' {
        if i + 1 < len && chars[i + 1].to_int().unsafe_to_char() == '"' {
          field.write_char('"')
          i = i + 2
          continue
        } else {
          in_quotes = false
          i = i + 1
          continue
        }
      } else {
        field.write_char(ch)
        i = i + 1
        continue
      }
    } else if ch == '"' && !field_started {
      in_quotes = true
      field_started = true
      i = i + 1
      continue
    } else if ch == delimiter {
      row.push(field.to_string())
      field.reset()
      field_started = false
      i = i + 1
      continue
    } else if ch == '\r' {
      if i + 1 < len && chars[i + 1].to_int().unsafe_to_char() == '\n' {
        i = i + 1
      }
      row.push(field.to_string())
      field.reset()
      field_started = false
      rows.push(row)
      row = []
      i = i + 1
      continue
    } else if ch == '\n' {
      row.push(field.to_string())
      field.reset()
      field_started = false
      rows.push(row)
      row = []
      i = i + 1
      continue
    } else {
      field.write_char(ch)
      field_started = true
      i = i + 1
      continue
    }
  }
  if in_quotes {
    raise @col.Malformed("unterminated quoted CSV field")
  }
  if field_started || !row.is_empty() {
    row.push(field.to_string())
    rows.push(row)
  }
  rows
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
fn write_csv_field(
  sb : StringBuilder,
  value : String,
  delimiter : Char,
) -> Unit {
  let mut needs_quote = false
  for i in 0..<value.length() {
    let ch = value[i].to_int().unsafe_to_char()
    if ch == delimiter || ch == '"' || ch == '\n' || ch == '\r' {
      needs_quote = true
      break
    }
  }
  if !needs_quote {
    sb.write_string(value)
    return
  }
  sb.write_char('"')
  for i in 0..<value.length() {
    let ch = value[i].to_int().unsafe_to_char()
    if ch == '"' {
      sb.write_string("\"\"")
    } else {
      sb.write_char(ch)
    }
  }
  sb.write_char('"')
}

///|
pub fn write_csv(
  df : @col.DataFrame,
  options~ : CsvOptions = CsvOptions::default(),
) -> String {
  if df.width() == 0 {
    return ""
  }
  let sb = StringBuilder()
  if options.has_header {
    let names = df.column_names()
    for i, name in names {
      if i > 0 {
        sb.write_char(options.delimiter)
      }
      write_csv_field(sb, name, options.delimiter)
    }
    sb.write_char('\n')
  }
  let cols = df.columns()
  for r in 0..<df.height() {
    for c, s in cols {
      if c > 0 {
        sb.write_char(options.delimiter)
      }
      if !s.is_null(r) {
        write_csv_field(sb, s.get(r).to_display(), options.delimiter)
      }
    }
    sb.write_char('\n')
  }
  sb.to_string()
}
