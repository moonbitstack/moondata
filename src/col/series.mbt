///|
#derive(Eq, Debug)
priv enum ColData {
  I64(Array[Int64])
  I32(Array[Int32])
  F64(Array[Double])
  F32(Array[Float])
  Bool(Array[Bool])
  Str(Array[String])
  Date(Array[Int32])
  Timestamp(Array[Int64])
  Binary(Array[Bytes])
  Cat(Array[Int32], Array[String])
  Vec(Array[Array[Float]])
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
/// Column name.
pub fn Series::name(self : Series) -> String {
  self.name
}

///|
/// Column logical data type.
pub fn Series::dtype(self : Series) -> DType {
  self.dtype
}

///|
/// Number of rows in the series.
pub fn Series::len(self : Series) -> Int32 {
  self.valid.length()
}

///|
/// True when the series has zero rows.
pub fn Series::is_empty(self : Series) -> Bool {
  self.valid.is_empty()
}

///|
/// True when the element at `index` is null or out of bounds.
pub fn Series::is_null(self : Series, index : Int32) -> Bool {
  if index < 0 || index >= self.valid.length() {
    return true
  }
  !self.valid[index]
}

///|
/// Count of null elements in the series.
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
/// Read the scalar value at `index`, returning `Null` for missing or out-of-bounds slots.
#alias("_[_]")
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
    I32(a) => I32(a[index])
    F32(a) => F32(a[index])
    Cat(codes, dict) => {
      let c = codes[index]
      let lbl = if c >= 0 && c < dict.length() { dict[c] } else { "" }
      Cat(c, lbl)
    }
    Vec(a) => Vec(a[index])
  }
}

///|
/// Iterate over all scalars in row order.
pub fn Series::iter(self : Series) -> Iter[Scalar] {
  let n = self.len()
  let mut i = 0
  Iter(fn() {
    if i >= n {
      None
    } else {
      let v = self.get(i)
      i = i + 1
      Some(v)
    }
  })
}

///|
/// Return a shallow copy of this series under a new column name.
pub fn Series::rename(self : Series, name : String) -> Series {
  { ..self, name, }
}

///|
/// Slice `len` rows starting at `offset`, clamped to series bounds.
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
/// Slice a `Series` with half-open bounds `s[start:end]`.
#alias("_[_:_]")
pub fn Series::slice_view(
  self : Series,
  start~ : Int32 = 0,
  end? : Int32,
) -> Series {
  let stop = match end {
    Some(e) => e
    None => self.len()
  }
  self.slice(start, stop - start)
}

///|
/// Gather rows at `indices`; negative or out-of-range indices produce nulls.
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
    I32(a) => {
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
      { name: self.name, dtype: self.dtype, valid, data: I32(out), }
    }
    F32(a) => {
      let out : Array[Float] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx])
        } else {
          valid.push(false)
          out.push(0.0F)
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: F32(out), }
    }
    Cat(codes, dict) => {
      let out : Array[Int32] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(codes[idx])
        } else {
          valid.push(false)
          out.push(-1)
        }
      }
      {
        name: self.name,
        dtype: self.dtype,
        valid,
        data: Cat(out, dict.copy()),
      }
    }
    Vec(a) => {
      let dim = match self.dtype {
        FixedList(d) => d
        _ => 0
      }
      let out : Array[Array[Float]] = []
      for idx in indices {
        if idx >= 0 && idx < n && self.valid[idx] {
          valid.push(true)
          out.push(a[idx].copy())
        } else {
          valid.push(false)
          out.push(Array::make(dim, 0.0F))
        }
      }
      { name: self.name, dtype: self.dtype, valid, data: Vec(out), }
    }
  }
}

///|
/// Filter rows using a boolean mask of equal length.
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
