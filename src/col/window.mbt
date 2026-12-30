///|
/// Sum of non-null elements, preserving `Int64` for `Int64` columns.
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
/// Arithmetic mean of non-null numeric elements.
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
/// Minimum non-null element.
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
/// Maximum non-null element.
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
/// Sample standard deviation (`ddof=1`) of non-null numeric elements.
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
/// Fixed-width trailing rolling sum; yields null until `window` non-null rows exist.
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
/// Fixed-width trailing rolling mean; yields null until `window` non-null rows exist.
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
/// Shift values by `offset` rows, filling vacated positions with nulls.
pub fn Series::shift(self : Series, offset : Int32) -> Series {
  let indices : Array[Int32] = []
  for i in 0..<self.len() {
    indices.push(i - offset)
  }
  self.take(indices)
}

///|
/// Ordinal ascending rank (`1..=N`) of non-null elements.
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
