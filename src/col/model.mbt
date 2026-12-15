///|
/// Project a `DType` into its corresponding `@moonmodel.Type` and `@moonmodel.Check` constraint.
pub fn DType::to_model_type(
  self : DType,
) -> (@moonmodel.Type, @moonmodel.Check) {
  match self {
    Int64 =>
      (
        @moonmodel.Type::Wire(@moonmodel.Layout::new(Int, bits=64)),
        @moonmodel.check,
      )
    Int32 =>
      (
        @moonmodel.Type::Wire(@moonmodel.Layout::new(Int, bits=32)),
        @moonmodel.check,
      )
    Float64 =>
      (
        @moonmodel.Type::Wire(@moonmodel.Layout::new(Real, bits=64)),
        @moonmodel.check,
      )
    Float32 =>
      (
        @moonmodel.Type::Wire(@moonmodel.Layout::new(Real, bits=32)),
        @moonmodel.check,
      )
    Bool => (@moonmodel.Type::Bool, @moonmodel.check)
    Str => (@moonmodel.Type::Text, @moonmodel.check)
    Date => (@moonmodel.Type::Text, @moonmodel.Check::new(format="date"))
    Timestamp => (@moonmodel.Type::Stamp, @moonmodel.check)
    Binary => (@moonmodel.Type::Bytes, @moonmodel.check)
    Categorical =>
      (@moonmodel.Type::Text, @moonmodel.Check::new(format="categorical"))
    FixedList(dim) =>
      (
        @moonmodel.Type::List(
          @moonmodel.Type::Wire(@moonmodel.Layout::new(Real, bits=32)),
        ),
        @moonmodel.Check::new(shortest=dim, longest=dim),
      )
  }
}

///|
/// Recover a `DType` from a `@moonmodel.Type` and optional `@moonmodel.Check`.
pub fn DType::from_model_type(
  kind : @moonmodel.Type,
  check~ : @moonmodel.Check = @moonmodel.check,
) -> DType raise Refused {
  match kind {
    Wire(layout) =>
      match (layout.kind, layout.bits) {
        (Int, Some(32)) => Int32
        (Int, Some(64)) | (Int, None) => Int64
        (Real, Some(32)) => Float32
        (Real, Some(64)) | (Real, None) => Float64
        _ => raise TypeMismatch("unsupported moonmodel wire layout")
      }
    Int | Big => Int64
    Real => Float64
    Bool => Bool
    Text =>
      match check.format {
        Some("date") => Date
        Some("categorical") => Categorical
        _ => Str
      }
    Stamp => Timestamp
    Bytes => Binary
    List(elem) => {
      let ok_elem = match elem {
        Real => true
        Wire(layout) =>
          match (layout.kind, layout.bits) {
            (Real, Some(32)) | (Real, Some(64)) | (Real, None) => true
            _ => false
          }
        _ => false
      }
      guard ok_elem else {
        raise TypeMismatch("moonmodel list element must be 32-bit float")
      }
      match (check.shortest, check.longest) {
        (Some(d1), Some(d2)) if d1 == d2 && d1 > 0 => FixedList(d1)
        _ =>
          raise TypeMismatch(
            "moonmodel list requires matching positive shortest/longest bounds",
          )
      }
    }
    Dict(_) | Ref(_) | Nest(_) | Any | Raw(_) =>
      raise TypeMismatch("unsupported moonmodel type for moondata column")
  }
}

///|
/// Project a `Field` into a `@moonmodel.Field`.
pub fn Field::to_model_field(
  self : Field,
  doc~ : String = "",
) -> @moonmodel.Field {
  let (kind, check) = self.dtype.to_model_type()
  @moonmodel.Field::new(
    self.name,
    kind,
    required=!self.nullable,
    nullable=self.nullable,
    doc~,
    check~,
  )
}

///|
/// Recover a `Field` from a `@moonmodel.Field`.
pub fn Field::from_model_field(field : @moonmodel.Field) -> Field raise Refused {
  let dtype = DType::from_model_type(field.kind, check=field.check)
  Field::new(field.name, dtype, nullable=field.nullable || !field.required)
}

///|
/// Project a `Schema` into a `@moonmodel.Model`.
pub fn Schema::to_model(
  self : Schema,
  name : String,
  doc~ : String = "",
) -> @moonmodel.Model {
  let fields = self.fields.map(fn(f) { f.to_model_field() })
  @moonmodel.Model::new(name, fields, doc~)
}

///|
/// Recover a `Schema` from a `@moonmodel.Model`.
pub fn Schema::from_model(model : @moonmodel.Model) -> Schema raise Refused {
  let seen : Map[String, Bool] = Map([])
  let fields : Array[Field] = []
  for f in model.fields {
    if seen.contains(f.name) {
      raise DuplicateColumn(f.name)
    }
    seen[f.name] = true
    fields.push(Field::from_model_field(f))
  }
  Schema::new(fields)
}

///|
/// Project this `DataFrame`'s inferred schema into a `@moonmodel.Model`.
pub fn DataFrame::to_model(
  self : DataFrame,
  name : String,
  doc~ : String = "",
) -> @moonmodel.Model {
  self.schema().to_model(name, doc~)
}

///|
/// Validate that this `DataFrame` conforms to `model` (presence, dtype, and nullability).
pub fn DataFrame::validate_model(
  self : DataFrame,
  model : @moonmodel.Model,
) -> Unit raise Refused {
  let expected = Schema::from_model(model)
  for f in expected.fields {
    let series = self.column(f.name)
    if series.dtype() != f.dtype {
      raise TypeMismatch(
        "column \"\{f.name}\" has dtype \{series.dtype().label()}, expected \{f.dtype.label()}",
      )
    }
    if !f.nullable && series.null_count() > 0 {
      raise TypeMismatch(
        "non-nullable column \"\{f.name}\" contains \{series.null_count()} nulls",
      )
    }
  }
}
