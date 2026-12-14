///|
#derive(Eq, Debug)
pub(all) enum DType {
  Int64
  Int32
  Float64
  Float32
  Bool
  Str
  Date
  Timestamp
  Binary
  Categorical
  FixedList(Int32)
}

///|
pub fn DType::label(self : DType) -> String {
  match self {
    Int64 => "i64"
    Int32 => "i32"
    Float64 => "f64"
    Float32 => "f32"
    Bool => "bool"
    Str => "str"
    Date => "date"
    Timestamp => "timestamp"
    Binary => "binary"
    Categorical => "categorical"
    FixedList(dim) => "list[f32;\{dim}]"
  }
}

///|
#derive(Eq, Debug)
pub(all) enum Scalar {
  Null
  I64(Int64)
  I32(Int32)
  F64(Double)
  F32(Float)
  Bool(Bool)
  Str(String)
  Date(Int32)
  Timestamp(Int64)
  Binary(Bytes)
  Cat(Int32, String)
  Vec(Array[Float])
}

///|
pub fn Scalar::as_f64(self : Scalar) -> Double? {
  match self {
    F64(v) => Some(v)
    F32(v) => Some(v.to_double())
    I64(v) => Some(v.to_double())
    I32(v) => Some(v.to_double())
    Bool(b) => Some(if b { 1.0 } else { 0.0 })
    Date(d) => Some(d.to_double())
    Timestamp(t) => Some(t.to_double())
    _ => None
  }
}

///|
pub fn Scalar::as_i64(self : Scalar) -> Int64? {
  match self {
    I64(v) => Some(v)
    I32(v) => Some(v.to_int64())
    F64(v) => Some(v.to_int64())
    F32(v) => Some(v.to_double().to_int64())
    Bool(b) => Some(if b { 1L } else { 0L })
    Date(d) => Some(d.to_int64())
    Timestamp(t) => Some(t)
    Cat(code, _) => Some(code.to_int64())
    _ => None
  }
}

///|
pub fn Scalar::as_bool(self : Scalar) -> Bool? {
  match self {
    Bool(b) => Some(b)
    I64(v) => Some(v != 0L)
    F64(v) => Some(v != 0.0)
    _ => None
  }
}

///|
pub fn Scalar::to_display(self : Scalar) -> String {
  match self {
    Null => "null"
    I64(v) => v.to_string()
    I32(v) => v.to_string()
    F64(v) => v.to_string()
    F32(v) => v.to_string()
    Bool(b) => b.to_string()
    Str(s) => s
    Date(d) => "date(\{d})"
    Timestamp(t) => "ts(\{t})"
    Binary(b) => "<bytes:\{b.length()}>"
    Cat(_, label) => label
    Vec(v) => "<vec:\{v.length()}>"
  }
}

///|
/// Total order with `Null` sorting last.
pub fn Scalar::compare(self : Scalar, other : Scalar) -> Int32 {
  match (self, other) {
    (Null, Null) => 0
    (Null, _) => 1
    (_, Null) => -1
    (I64(a), I64(b)) => if a < b { -1 } else if a > b { 1 } else { 0 }
    (F64(a), F64(b)) => if a < b { -1 } else if a > b { 1 } else { 0 }
    (I64(a), F64(b)) => {
      let da = a.to_double()
      if da < b {
        -1
      } else if da > b {
        1
      } else {
        0
      }
    }
    (F64(a), I64(b)) => {
      let db = b.to_double()
      if a < db {
        -1
      } else if a > db {
        1
      } else {
        0
      }
    }
    (Bool(a), Bool(b)) =>
      match (a, b) {
        (false, true) => -1
        (true, false) => 1
        _ => 0
      }
    (Str(a), Str(b)) => if a < b { -1 } else if a > b { 1 } else { 0 }
    (Date(a), Date(b)) => if a < b { -1 } else if a > b { 1 } else { 0 }
    (Timestamp(a), Timestamp(b)) =>
      if a < b {
        -1
      } else if a > b {
        1
      } else {
        0
      }
    _ => {
      let sa = self.to_display()
      let sb = other.to_display()
      if sa < sb {
        -1
      } else if sa > sb {
        1
      } else {
        0
      }
    }
  }
}

///|
#derive(Eq, Debug)
pub(all) struct Field {
  name : String
  dtype : DType
  nullable : Bool
}

///|
pub fn Field::new(
  name : String,
  dtype : DType,
  nullable~ : Bool = true,
) -> Field {
  { name, dtype, nullable, }
}

///|
#derive(Eq, Debug)
pub(all) struct Schema {
  fields : Array[Field]
}

///|
pub fn Schema::new(fields : Array[Field]) -> Schema {
  { fields, }
}

///|
pub fn Schema::len(self : Schema) -> Int32 {
  self.fields.length()
}

///|
pub fn Schema::names(self : Schema) -> Array[String] {
  self.fields.map(fn(f) { f.name })
}

///|
pub fn Schema::field(self : Schema, name : String) -> Field? {
  for f in self.fields {
    if f.name == name {
      return Some(f)
    }
  }
  None
}
