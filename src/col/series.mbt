///|
#derive(Eq, Debug)
priv enum ColData {
  I64(Array[Int64])
  F64(Array[Double])
  Bool(Array[Bool])
  Str(Array[String])
  Date(Array[Int32])
  Timestamp(Array[Int64])
  Binary(Array[Bytes])
}

///|
/// Named typed columnar vector with explicit per-element validity bitmap.
#derive(Eq, Debug)
pub struct Series {
  name : String
  dtype : DType
  valid : Array[Bool]
  priv data : ColData
}

///|
pub fn Series::from_i64(name : String, values : Array[Int64]) -> Series {
  {
    name,
    dtype: Int64,
    valid: Array::make(values.length(), true),
    data: I64(values.copy()),
  }
}

///|
pub fn Series::from_f64(name : String, values : Array[Double]) -> Series {
  {
    name,
    dtype: Float64,
    valid: Array::make(values.length(), true),
    data: F64(values.copy()),
  }
}

///|
pub fn Series::from_bool(name : String, values : Array[Bool]) -> Series {
  {
    name,
    dtype: Bool,
    valid: Array::make(values.length(), true),
    data: Bool(values.copy()),
  }
}

///|
pub fn Series::from_str(name : String, values : Array[String]) -> Series {
  {
    name,
    dtype: Str,
    valid: Array::make(values.length(), true),
    data: Str(values.copy()),
  }
}

///|
pub fn Series::from_dates(name : String, days : Array[Int32]) -> Series {
  {
    name,
    dtype: Date,
    valid: Array::make(days.length(), true),
    data: Date(days.copy()),
  }
}

///|
pub fn Series::from_timestamps(name : String, millis : Array[Int64]) -> Series {
  {
    name,
    dtype: Timestamp,
    valid: Array::make(millis.length(), true),
    data: Timestamp(millis.copy()),
  }
}

///|
pub fn Series::from_binary(name : String, values : Array[Bytes]) -> Series {
  {
    name,
    dtype: Binary,
    valid: Array::make(values.length(), true),
    data: Binary(values.copy()),
  }
}

///|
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

///|
pub fn Series::from_scalars(
  name : String,
  dtype : DType,
  scalars : Array[Scalar],
) -> Series raise Refused {
  let valid : Array[Bool] = []
  match dtype {
    Int64 => {
      let out : Array[Int64] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0L)
          }
          _ =>
            match s.as_i64() {
              Some(v) => {
                valid.push(true)
                out.push(v)
              }
              None => raise TypeMismatch("cannot coerce scalar to i64")
            }
        }
      }
      { name, dtype, valid, data: I64(out), }
    }
    Float64 => {
      let out : Array[Double] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0.0)
          }
          _ =>
            match s.as_f64() {
              Some(v) => {
                valid.push(true)
                out.push(v)
              }
              None => raise TypeMismatch("cannot coerce scalar to f64")
            }
        }
      }
      { name, dtype, valid, data: F64(out), }
    }
    Bool => {
      let out : Array[Bool] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(false)
          }
          _ =>
            match s.as_bool() {
              Some(v) => {
                valid.push(true)
                out.push(v)
              }
              None => raise TypeMismatch("cannot coerce scalar to bool")
            }
        }
      }
      { name, dtype, valid, data: Bool(out), }
    }
    Str => {
      let out : Array[String] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push("")
          }
          Str(v) => {
            valid.push(true)
            out.push(v)
          }
          other => {
            valid.push(true)
            out.push(other.to_display())
          }
        }
      }
      { name, dtype, valid, data: Str(out), }
    }
    Date => {
      let out : Array[Int32] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0)
          }
          Date(d) => {
            valid.push(true)
            out.push(d)
          }
          I64(v) => {
            valid.push(true)
            out.push(v.to_int())
          }
          _ => raise TypeMismatch("cannot coerce scalar to date")
        }
      }
      { name, dtype, valid, data: Date(out), }
    }
    Timestamp => {
      let out : Array[Int64] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0L)
          }
          Timestamp(t) => {
            valid.push(true)
            out.push(t)
          }
          I64(v) => {
            valid.push(true)
            out.push(v)
          }
          _ => raise TypeMismatch("cannot coerce scalar to timestamp")
        }
      }
      { name, dtype, valid, data: Timestamp(out), }
    }
    Binary => {
      let out : Array[Bytes] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(b"")
          }
          Binary(b) => {
            valid.push(true)
            out.push(b)
          }
          _ => raise TypeMismatch("cannot coerce scalar to binary")
        }
      }
      { name, dtype, valid, data: Binary(out), }
    }
  }
}

///|
pub fn Series::from_ndarray(
  name : String,
  nd : @moonvec.NDArray,
) -> Series raise Refused {
  let vals = nd.to_doubles() catch {
    _ => raise Malformed("moonvec conversion failed")
  }
  Series::from_f64(name, vals)
}

///|
pub fn Series::to_ndarray(self : Series) -> @moonvec.NDArray raise Refused {
  let out : Array[Double] = []
  for i in 0..<self.len() {
    if !self.valid[i] {
      raise TypeMismatch(
        "cannot convert series \"\{self.name}\" with nulls to NDArray",
      )
    }
    match self.get(i).as_f64() {
      Some(v) => out.push(v)
      None => raise TypeMismatch("column \"\{self.name}\" is not numeric")
    }
  }
  @moonvec.array(out) catch {
    _ => raise Broken("moonvec array error")
  }
}

///|
pub fn Series::name(self : Series) -> String {
  self.name
}

///|
pub fn Series::dtype(self : Series) -> DType {
  self.dtype
}

///|
pub fn Series::len(self : Series) -> Int32 {
  self.valid.length()
}

///|
pub fn Series::is_empty(self : Series) -> Bool {
  self.valid.is_empty()
}

///|
pub fn Series::is_null(self : Series, index : Int32) -> Bool {
  if index < 0 || index >= self.valid.length() {
    return true
  }
  !self.valid[index]
}

///|
pub fn Series::null_count(self : Series) -> Int32 {
  let mut count = 0
  for ok in self.valid {
    if !ok {
      count = count + 1
    }
  }
  count
}

///|
pub fn Series::get(self : Series, index : Int32) -> Scalar {
  if index < 0 || index >= self.valid.length() || !self.valid[index] {
    return Null
  }
  match self.data {
    I64(a) => I64(a[index])
    F64(a) => F64(a[index])
    Bool(a) => Bool(a[index])
    Str(a) => Str(a[index])
    Date(a) => Date(a[index])
    Timestamp(a) => Timestamp(a[index])
    Binary(a) => Binary(a[index])
  }
}

///|
pub fn Series::rename(self : Series, name : String) -> Series {
  { ..self, name, }
}

///|
pub fn Series::slice(self : Series, offset : Int32, len : Int32) -> Series {
  let n = self.len()
  let start = if offset < 0 { 0 } else if offset > n { n } else { offset }
  let stop = if len <= 0 {
    start
  } else if start + len > n {
    n
  } else {
    start + len
  }
  let indices : Array[Int32] = []
  for i in start..<stop {
    indices.push(i)
  }
  self.take(indices)
}

///|
pub fn Series::take(self : Series, indices : Array[Int32]) -> Series {
  let n = self.len()
  let valid : Array[Bool] = []
  match self.data {
    I64(a) => {
      let out : Array[Int64] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(0L)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: I64(out), }
    }
    F64(a) => {
      let out : Array[Double] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(0.0)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: F64(out), }
    }
    Bool(a) => {
      let out : Array[Bool] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(false)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Bool(out), }
    }
    Str(a) => {
      let out : Array[String] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push("")
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Str(out), }
    }
    Date(a) => {
      let out : Array[Int32] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(0)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Date(out), }
    }
    Timestamp(a) => {
      let out : Array[Int64] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(0L)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Timestamp(out), }
    }
    Binary(a) => {
      let out : Array[Bytes] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(b"")
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Binary(out), }
    }
  }
}

///|
pub fn Series::filter_mask(
  self : Series,
  mask : Array[Bool],
) -> Series raise Refused {
  if mask.length() != self.len() {
    raise ShapeMismatch(
      "mask length \{mask.length()} != series length \{self.len()}",
    )
  }
  let indices : Array[Int32] = []
  for i, keep in mask {
    if keep {
      indices.push(i)
    }
  }
  self.take(indices)
}

///|
pub fn Series::cast(self : Series, target : DType) -> Series raise Refused {
  if self.dtype == target {
    return self
  }
  let scalars : Array[Scalar] = []
  for i in 0..<self.len() {
    scalars.push(self.get(i))
  }
  Series::from_scalars(self.name, target, scalars)
}

///|
pub fn Series::fill_null(self : Series, value : Scalar) -> Series raise Refused {
  let scalars : Array[Scalar] = []
  for i in 0..<self.len() {
    let s = self.get(i)
    scalars.push(if s == Null { value } else { s })
  }
  Series::from_scalars(self.name, self.dtype, scalars)
}

///|
pub fn Series::drop_nulls(self : Series) -> Series {
  let indices : Array[Int32] = []
  for i, ok in self.valid {
    if ok {
      indices.push(i)
    }
  }
  self.take(indices)
}

///|
pub fn Series::unique(self : Series) -> Series {
  let seen : Map[String, Bool] = Map([])
  let indices : Array[Int32] = []
  for i in 0..<self.len() {
    let key = if self.valid[i] {
      "v:" + self.get(i).to_display()
    } else {
      "null"
    }
    if !seen.contains(key) {
      seen[key] = true
      indices.push(i)
    }
  }
  self.take(indices)
}

///|
pub fn Series::n_unique(self : Series) -> Int32 {
  self.unique().len()
}

///|
pub fn Series::count(self : Series) -> Int32 {
  let mut c = 0
  for ok in self.valid {
    if ok {
      c = c + 1
    }
  }
  c
}

///|
pub fn Series::sum(self : Series) -> Scalar {
  if self.dtype == Int64 {
    let mut acc = 0L
    let mut has = false
    for i in 0..<self.len() {
      match self.get(i) {
        I64(v) => {
          acc = acc + v
          has = true
        }
        _ => ()
      }
    }
    return if has { I64(acc) } else { Null }
  }
  let mut acc = 0.0
  let mut has = false
  for i in 0..<self.len() {
    match self.get(i).as_f64() {
      Some(v) => {
        acc = acc + v
        has = true
      }
      None => ()
    }
  }
  if has {
    F64(acc)
  } else {
    Null
  }
}

///|
pub fn Series::mean(self : Series) -> Scalar {
  let mut acc = 0.0
  let mut cnt = 0
  for i in 0..<self.len() {
    match self.get(i).as_f64() {
      Some(v) => {
        acc = acc + v
        cnt = cnt + 1
      }
      None => ()
    }
  }
  if cnt == 0 {
    Null
  } else {
    F64(acc / cnt.to_double())
  }
}

///|
pub fn Series::min(self : Series) -> Scalar {
  let mut best = Null
  for i in 0..<self.len() {
    let s = self.get(i)
    if s == Null {
      continue
    }
    if best == Null || s.compare(best) < 0 {
      best = s
    }
  }
  best
}

///|
pub fn Series::max(self : Series) -> Scalar {
  let mut best = Null
  for i in 0..<self.len() {
    let s = self.get(i)
    if s == Null {
      continue
    }
    if best == Null || s.compare(best) > 0 {
      best = s
    }
  }
  best
}

///|
pub fn Series::std(self : Series) -> Scalar {
  let mut sum = 0.0
  let mut cnt = 0
  for i in 0..<self.len() {
    match self.get(i).as_f64() {
      Some(v) => {
        sum = sum + v
        cnt = cnt + 1
      }
      None => ()
    }
  }
  if cnt <= 1 {
    return Null
  }
  let mean = sum / cnt.to_double()
  let mut sq = 0.0
  for i in 0..<self.len() {
    match self.get(i).as_f64() {
      Some(v) => {
        let d = v - mean
        sq = sq + d * d
      }
      None => ()
    }
  }
  F64((sq / (cnt - 1).to_double()).sqrt())
}

///|
pub fn Series::rolling_sum(self : Series, window : Int32) -> Series {
  let w = if window < 1 { 1 } else { window }
  let out : Array[Double?] = []
  for i in 0..<self.len() {
    if i + 1 < w {
      out.push(None)
    } else {
      let mut acc = 0.0
      let mut ok = true
      for j in (i + 1 - w)..<=i {
        match self.get(j).as_f64() {
          Some(v) => acc = acc + v
          None => {
            ok = false
            break
          }
        }
      }
      out.push(if ok { Some(acc) } else { None })
    }
  }
  Series::from_f64_opt(self.name, out)
}

///|
pub fn Series::rolling_mean(self : Series, window : Int32) -> Series {
  let w = if window < 1 { 1 } else { window }
  let summed = self.rolling_sum(w)
  let out : Array[Double?] = []
  for i in 0..<summed.len() {
    match summed.get(i).as_f64() {
      Some(v) => out.push(Some(v / w.to_double()))
      None => out.push(None)
    }
  }
  Series::from_f64_opt(self.name, out)
}

///|
pub fn Series::shift(self : Series, offset : Int32) -> Series {
  let indices : Array[Int32] = []
  for i in 0..<self.len() {
    indices.push(i - offset)
  }
  self.take(indices)
}

///|
pub fn Series::rank(self : Series) -> Series {
  let n = self.len()
  let order : Array[Int32] = []
  for i in 0..<n {
    if self.valid[i] {
      order.push(i)
    }
  }
  order.sort_by(fn(a, b) { self.get(a).compare(self.get(b)) })
  let out : Array[Int64?] = Array::make(n, None)
  for pos, idx in order {
    out[idx] = Some((pos + 1).to_int64())
  }
  Series::from_i64_opt(self.name, out)
}
