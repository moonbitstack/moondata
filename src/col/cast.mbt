///|
/// Cast this series to `target` dtype, preserving null positions.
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
/// Replace every null element with `value`.
pub fn Series::fill_null(self : Series, value : Scalar) -> Series raise Refused {
  let scalars : Array[Scalar] = []
  for i in 0..<self.len() {
    let s = self.get(i)
    scalars.push(if s == Null { value } else { s })
  }
  Series::from_scalars(self.name, self.dtype, scalars)
}

///|
/// Return a new series containing only non-null rows.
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
/// Keep the first occurrence of each distinct value (including null).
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
/// Number of distinct values in this series.
pub fn Series::n_unique(self : Series) -> Int32 {
  self.unique().len()
}

///|
/// Number of non-null elements in this series.
pub fn Series::count(self : Series) -> Int32 {
  let mut c = 0
  for ok in self.valid {
    if ok {
      c = c + 1
    }
  }
  c
}
