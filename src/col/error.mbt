///|
/// Unified error type across moondata (`Refused` / `Exceeded` / `Broken`).
#derive(Eq, Debug)
pub(all) suberror Refused {
  MissingColumn(String)
  DuplicateColumn(String)
  ShapeMismatch(String)
  TypeMismatch(String)
  Malformed(String)
  Exceeded(limit~ : Int32, got~ : Int32)
  Broken(String)
}

///|
/// Human-readable error message describing the refusal or limit failure.
pub fn Refused::message(self : Refused) -> String {
  match self {
    MissingColumn(name) => "missing column: \"\{name}\""
    DuplicateColumn(name) => "duplicate column: \"\{name}\""
    ShapeMismatch(msg) => "shape mismatch: \{msg}"
    TypeMismatch(msg) => "type mismatch: \{msg}"
    Malformed(msg) => "malformed input: \{msg}"
    Exceeded(limit~, got~) => "limit exceeded: limit=\{limit}, got=\{got}"
    Broken(msg) => "broken state: \{msg}"
  }
}

///|
/// Map a `Refused` error to the cross-stack `@moonward.ErrorClass`.
pub fn Refused::error_class(self : Refused) -> @moonward.ErrorClass {
  match self {
    Exceeded(..) => @moonward.ErrorClass::Exceeded
    Broken(_) => @moonward.ErrorClass::Broken
    MissingColumn(_)
    | DuplicateColumn(_)
    | ShapeMismatch(_)
    | TypeMismatch(_)
    | Malformed(_) => @moonward.ErrorClass::Refused
  }
}

///|
pub impl @moonward.ErrorClassified for Refused with fn error_class(self) {
  Refused::error_class(self)
}
