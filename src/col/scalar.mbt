///|
/// Construct a typed `Series` by coercing an array of `Scalar` values.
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
    Int32 => {
      let out : Array[Int32] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0)
          }
          I32(v) => {
            valid.push(true)
            out.push(v)
          }
          I64(v) => {
            valid.push(true)
            out.push(v.to_int())
          }
          _ => raise TypeMismatch("cannot coerce scalar to i32")
        }
      }
      { name, dtype, valid, data: I32(out), }
    }
    Float32 => {
      let out : Array[Float] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(0.0F)
          }
          F32(v) => {
            valid.push(true)
            out.push(v)
          }
          F64(v) => {
            valid.push(true)
            out.push(Float::from_double(v))
          }
          I64(v) => {
            valid.push(true)
            out.push(Float::from_int64(v))
          }
          _ => raise TypeMismatch("cannot coerce scalar to f32")
        }
      }
      { name, dtype, valid, data: F32(out), }
    }
    Categorical => {
      let codes : Array[Int32] = []
      let dict : Array[String] = []
      let seen : Map[String, Int32] = Map([])
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            codes.push(-1)
          }
          Cat(_, label) | Str(label) => {
            valid.push(true)
            let code = match seen.get(label) {
              Some(c) => c
              None => {
                let c = dict.length()
                dict.push(label)
                seen[label] = c
                c
              }
            }
            codes.push(code)
          }
          _ => raise TypeMismatch("cannot coerce scalar to categorical")
        }
      }
      { name, dtype, valid, data: Cat(codes, dict), }
    }
    FixedList(dim) => {
      let out : Array[Array[Float]] = []
      for s in scalars {
        match s {
          Null => {
            valid.push(false)
            out.push(Array::make(dim, 0.0F))
          }
          Vec(v) => {
            if v.length() != dim {
              raise ShapeMismatch(
                "expected FixedList(\{dim}), got \{v.length()}",
              )
            }
            valid.push(true)
            out.push(v.copy())
          }
          _ => raise TypeMismatch("cannot coerce scalar to fixed_list")
        }
      }
      { name, dtype, valid, data: Vec(out), }
    }
  }
}

///|
/// Construct a `Float64` series from a `@moonvec.NDArray`.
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
/// Copy a non-null numeric series into a 1D `Float64` `@moonvec.NDArray`.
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
/// Return a contiguous 1D `@moonvec.NDArray` view preserving `Float64`/`Float32` dtype.
/// Rejects columns containing nulls or non-floating dtypes with `Refused`.
pub fn Series::as_ndarray_view(self : Series) -> @moonvec.NDArray raise Refused {
  if self.null_count() > 0 {
    raise TypeMismatch(
      "cannot view series \"\{self.name}\" with nulls as contiguous NDArray",
    )
  }
  match self.data {
    F64(a) =>
      @moonvec.from_doubles(a, [a.length()], dtype=@moonvec.F64) catch {
        _ => raise Broken("moonvec f64 view failed")
      }
    F32(a) => {
      let n = a.length()
      let raw = FixedArray::make(n * 4, b'\x00')
      for i = 0; i < n; i = i + 1 {
        let bits = a[i].reinterpret_as_uint()
        let base = i * 4
        raw[base] = (bits & 0xffU).to_byte()
        raw[base + 1] = ((bits >> 8) & 0xffU).to_byte()
        raw[base + 2] = ((bits >> 16) & 0xffU).to_byte()
        raw[base + 3] = ((bits >> 24) & 0xffU).to_byte()
      }
      @moonvec.from_bytes_view(
        Bytes::from_array(raw[:])[:],
        [n],
        dtype=@moonvec.F32,
      ) catch {
        _ => raise Broken("moonvec f32 view failed")
      }
    }
    _ =>
      raise TypeMismatch(
        "as_ndarray_view requires non-null Float64 or Float32 series, got \{self.dtype.label()}",
      )
  }
}
