///|
/// Construct an `Int64` series without nulls.
pub fn Series::from_i64(name : String, values : Array[Int64]) -> Series {
  {
    name,
    dtype: Int64,
    valid: Array::make(values.length(), true),
    data: I64(values.copy()),
  }
}

///|
/// Construct a `Float64` series without nulls.
pub fn Series::from_f64(name : String, values : Array[Double]) -> Series {
  {
    name,
    dtype: Float64,
    valid: Array::make(values.length(), true),
    data: F64(values.copy()),
  }
}

///|
/// Construct a `Bool` series without nulls.
pub fn Series::from_bool(name : String, values : Array[Bool]) -> Series {
  {
    name,
    dtype: Bool,
    valid: Array::make(values.length(), true),
    data: Bool(values.copy()),
  }
}

///|
/// Construct a UTF-8 `Str` series without nulls.
pub fn Series::from_str(name : String, values : Array[String]) -> Series {
  {
    name,
    dtype: Str,
    valid: Array::make(values.length(), true),
    data: Str(values.copy()),
  }
}

///|
/// Construct a `Date` series from epoch day counts.
pub fn Series::from_dates(name : String, days : Array[Int32]) -> Series {
  {
    name,
    dtype: Date,
    valid: Array::make(days.length(), true),
    data: Date(days.copy()),
  }
}

///|
/// Construct a `Timestamp` series from Unix epoch milliseconds.
pub fn Series::from_timestamps(name : String, millis : Array[Int64]) -> Series {
  {
    name,
    dtype: Timestamp,
    valid: Array::make(millis.length(), true),
    data: Timestamp(millis.copy()),
  }
}

///|
/// Construct a `Binary` series from byte buffers.
pub fn Series::from_binary(name : String, values : Array[Bytes]) -> Series {
  {
    name,
    dtype: Binary,
    valid: Array::make(values.length(), true),
    data: Binary(values.copy()),
  }
}

///|
/// Construct an `Int32` series without nulls.
pub fn Series::from_i32(name : String, values : Array[Int32]) -> Series {
  {
    name,
    dtype: Int32,
    valid: Array::make(values.length(), true),
    data: I32(values.copy()),
  }
}

///|
/// Construct a `Float32` series without nulls.
pub fn Series::from_f32(name : String, values : Array[Float]) -> Series {
  {
    name,
    dtype: Float32,
    valid: Array::make(values.length(), true),
    data: F32(values.copy()),
  }
}

///|
/// Construct a dictionary-encoded `Categorical` series from string labels.
pub fn Series::from_categorical(
  name : String,
  labels : Array[String],
) -> Series {
  let codes : Array[Int32] = []
  let dict : Array[String] = []
  let seen : Map[String, Int32] = Map([])
  for lbl in labels {
    let code = match seen.get(lbl) {
      Some(c) => c
      None => {
        let c = dict.length()
        dict.push(lbl)
        seen[lbl] = c
        c
      }
    }
    codes.push(code)
  }
  {
    name,
    dtype: Categorical,
    valid: Array::make(labels.length(), true),
    data: Cat(codes, dict),
  }
}

///|
/// Construct a fixed-dimension `Float32` embedding vector series.
pub fn Series::from_fixed_list(
  name : String,
  dim : Int32,
  rows : Array[Array[Float]],
) -> Series raise Refused {
  if dim <= 0 {
    raise ShapeMismatch("FixedList dimension must be positive, got \{dim}")
  }
  let out : Array[Array[Float]] = []
  for r in rows {
    if r.length() != dim {
      raise ShapeMismatch("expected FixedList(\{dim}), got \{r.length()}")
    }
    out.push(r.copy())
  }
  {
    name,
    dtype: FixedList(dim),
    valid: Array::make(rows.length(), true),
    data: Vec(out),
  }
}

///|
/// Construct a nullable `Int64` series.
pub fn Series::from_i64_opt(name : String, values : Array[Int64?]) -> Series {
  let valid : Array[Bool] = []
  let out : Array[Int64] = []
  for v in values {
    match v {
      Some(x) => {
        valid.push(true)
        out.push(x)
      }
      None => {
        valid.push(false)
        out.push(0L)
      }
    }
  }
  { name, dtype: Int64, valid, data: I64(out), }
}

///|
/// Construct a nullable `Float64` series.
pub fn Series::from_f64_opt(name : String, values : Array[Double?]) -> Series {
  let valid : Array[Bool] = []
  let out : Array[Double] = []
  for v in values {
    match v {
      Some(x) => {
        valid.push(true)
        out.push(x)
      }
      None => {
        valid.push(false)
        out.push(0.0)
      }
    }
  }
  { name, dtype: Float64, valid, data: F64(out), }
}

///|
/// Construct a nullable `Bool` series.
pub fn Series::from_bool_opt(name : String, values : Array[Bool?]) -> Series {
  let valid : Array[Bool] = []
  let out : Array[Bool] = []
  for v in values {
    match v {
      Some(x) => {
        valid.push(true)
        out.push(x)
      }
      None => {
        valid.push(false)
        out.push(false)
      }
    }
  }
  { name, dtype: Bool, valid, data: Bool(out), }
}

///|
/// Construct a nullable UTF-8 `Str` series.
pub fn Series::from_str_opt(name : String, values : Array[String?]) -> Series {
  let valid : Array[Bool] = []
  let out : Array[String] = []
  for v in values {
    match v {
      Some(x) => {
        valid.push(true)
        out.push(x)
      }
      None => {
        valid.push(false)
        out.push("")
      }
    }
  }
  { name, dtype: Str, valid, data: Str(out), }
}
