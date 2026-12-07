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
