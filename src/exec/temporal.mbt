///|
fn replace_all_str(src : String, from : String, to : String) -> String {
  if from.is_empty() {
    return src
  }
  src.replace_all(old=from, new=to)
}

///|
fn slice_codepoints(src : String, start : Int32, end : Int32?) -> String {
  let chars : Array[Char] = []
  for ch in src {
    chars.push(ch)
  }
  let len = chars.length()
  let lo = if start < 0 {
    let adjusted = len + start
    if adjusted < 0 {
      0
    } else {
      adjusted
    }
  } else if start > len {
    len
  } else {
    start
  }
  let hi = match end {
    None => len
    Some(e) => {
      let raw = if e < 0 { len + e } else { e }
      if raw < lo {
        lo
      } else if raw > len {
        len
      } else {
        raw
      }
    }
  }
  let sb = StringBuilder()
  for i = lo; i < hi; i = i + 1 {
    sb.write_char(chars[i])
  }
  sb.to_string()
}

///|
fn eval_str_op(
  out_name : String,
  s : @col.Series,
  op : @expr.StrOp,
  n : Int32,
) -> @col.Series raise @col.Refused {
  match op {
    Contains(pat) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.contains(pat)))
          _ => raise @col.TypeMismatch("str_contains requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    StartsWith(prefix) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.has_prefix(prefix)))
          _ => raise @col.TypeMismatch("str_starts_with requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    EndsWith(suffix) => {
      let out : Array[Bool?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => out.push(Some(t.has_suffix(suffix)))
          _ => raise @col.TypeMismatch("str_ends_with requires string column")
        }
      }
      @col.Series::from_bool_opt(out_name, out)
    }
    Replace(from, to) => {
      let out : Array[String?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) =>
            out.push(Some(replace_all_str(t, from, to)))
          _ => raise @col.TypeMismatch("str_replace requires string column")
        }
      }
      @col.Series::from_str_opt(out_name, out)
    }
    Len => {
      let out : Array[Int64?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) => {
            let mut cnt = 0L
            for _ in t {
              cnt = cnt + 1L
            }
            out.push(Some(cnt))
          }
          _ => raise @col.TypeMismatch("str_len requires string column")
        }
      }
      @col.Series::from_i64_opt(out_name, out)
    }
    Slice(start, end) => {
      let out : Array[String?] = []
      for i in 0..<n {
        match s.get(i) {
          @col.Null => out.push(None)
          @col.Str(t) | @col.Cat(_, t) =>
            out.push(Some(slice_codepoints(t, start, end)))
          _ => raise @col.TypeMismatch("str_slice requires string column")
        }
      }
      @col.Series::from_str_opt(out_name, out)
    }
  }
}

///|
fn floor_div_i64(a : Int64, b : Int64) -> Int64 {
  let q = a / b
  let r = a % b
  if r < 0L {
    q - 1L
  } else {
    q
  }
}

///|
fn scalar_to_date_time(
  sc : @col.Scalar,
) -> (@moondate.Date, @moondate.Time, Int64, Bool) raise @col.Refused {
  match sc {
    @col.Date(days) => {
      let d = @moondate.Date::of_days(days)
      (d, @moondate.midnight, days.to_int64() * 86_400_000L, true)
    }
    @col.Timestamp(ms) => {
      let secs = floor_div_i64(ms, 1000L)
      let rem_ms = (ms - secs * 1000L).to_int()
      let m = @moondate.Moment::of_epoch(
        secs,
        nano=rem_ms * 1_000_000,
        zone=@moondate.Utc,
      )
      match m.date() {
        Some(d) => (d, m.time(), ms, false)
        None => raise @col.Malformed("invalid timestamp value \{ms}")
      }
    }
    _ =>
      raise @col.TypeMismatch("datetime expression requires Date or Timestamp")
  }
}

///|
fn eval_dt_op(
  out_name : String,
  s : @col.Series,
  op : @expr.DtOp,
  n : Int32,
) -> @col.Series raise @col.Refused {
  match op {
    Truncate(unit) => {
      let is_date = s.dtype() == @col.Date
      let out : Array[@col.Scalar] = []
      for i in 0..<n {
        let sc = s.get(i)
        if sc == @col.Null {
          out.push(@col.Null)
        } else {
          let (d, t, ms, _) = scalar_to_date_time(sc)
          match unit {
            Year => {
              let td = @moondate.Date::new(d.year, 1, 1) catch {
                _ => raise @col.Malformed("invalid year truncation")
              }
              if is_date {
                out.push(@col.Date(td.days()))
              } else {
                out.push(@col.Timestamp(td.days().to_int64() * 86_400_000L))
              }
            }
            Month => {
              let td = @moondate.Date::new(d.year, d.month, 1) catch {
                _ => raise @col.Malformed("invalid month truncation")
              }
              if is_date {
                out.push(@col.Date(td.days()))
              } else {
                out.push(@col.Timestamp(td.days().to_int64() * 86_400_000L))
              }
            }
            Day =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(d.days().to_int64() * 86_400_000L))
              }
            Hour =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                let base = d.days().to_int64() * 86_400_000L
                out.push(@col.Timestamp(base + t.hour.to_int64() * 3_600_000L))
              }
            Minute =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                let base = d.days().to_int64() * 86_400_000L
                out.push(
                  @col.Timestamp(
                    base +
                    t.hour.to_int64() * 3_600_000L +
                    t.minute.to_int64() * 60_000L,
                  ),
                )
              }
            Second =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(floor_div_i64(ms, 1000L) * 1000L))
              }
            Millisecond =>
              if is_date {
                out.push(@col.Date(d.days()))
              } else {
                out.push(@col.Timestamp(ms))
              }
          }
        }
      }
      @col.Series::from_scalars(out_name, s.dtype(), out)
    }
    _ => {
      let out : Array[Int64?] = []
      for i in 0..<n {
        let sc = s.get(i)
        if sc == @col.Null {
          out.push(None)
        } else {
          let (d, t, _, _) = scalar_to_date_time(sc)
          let v : Int64 = match op {
            Year => d.year.to_int64()
            Month => d.month.to_int64()
            Day => d.day.to_int64()
            Hour => t.hour.to_int64()
            Weekday => d.isoweekday().to_int64()
            Truncate(_) => 0L
          }
          out.push(Some(v))
        }
      }
      @col.Series::from_i64_opt(out_name, out)
    }
  }
}

///|
fn eval_dt_diff(
  out_name : String,
  ls : @col.Series,
  rs : @col.Series,
  unit : @expr.DtUnit,
  n : Int32,
) -> @col.Series raise @col.Refused {
  let out : Array[Int64?] = []
  for i in 0..<n {
    let a = ls.get(i)
    let b = rs.get(i)
    if a == @col.Null || b == @col.Null {
      out.push(None)
    } else {
      let (da, _, msa, _) = scalar_to_date_time(a)
      let (db, _, msb, _) = scalar_to_date_time(b)
      let diff_ms = msa - msb
      let val : Int64 = match unit {
        Year => (da.year - db.year).to_int64()
        Month => ((da.year - db.year) * 12 + (da.month - db.month)).to_int64()
        Day => (da.days() - db.days()).to_int64()
        Hour => diff_ms / 3_600_000L
        Minute => diff_ms / 60_000L
        Second => diff_ms / 1000L
        Millisecond => diff_ms
      }
      out.push(Some(val))
    }
  }
  @col.Series::from_i64_opt(out_name, out)
}
