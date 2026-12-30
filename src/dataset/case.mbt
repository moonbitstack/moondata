///|
/// Fingerprinted evaluation benchmark record shared by `mooneval` and `moonkoog/tune`.
#derive(Eq, Debug)
pub(all) struct EvalCase {
  id : String
  input : String
  expected : String
  reference_steps : Array[String]
  meta : Map[String, String]
}

///|
pub fn EvalCase::new(
  id : String,
  input : String,
  expected : String,
  reference_steps~ : Array[String] = [],
  meta~ : Map[String, String] = Map([]),
) -> EvalCase {
  let m : Map[String, String] = Map([])
  for k, v in meta {
    m[k] = v
  }
  { id, input, expected, reference_steps: reference_steps.copy(), meta: m, }
}

///|
/// Evaluation benchmark dataset with deterministic content fingerprinting and JSON round-trip.
pub struct CaseDataset {
  cases : Array[EvalCase]
  fp : String
}

///|
pub fn CaseDataset::new(cases : Array[EvalCase]) -> CaseDataset {
  let copied = cases.copy()
  let h = Hasher::new()
  h.write_string("cases")
  h.write_i32(copied.length())
  for c in copied {
    h.write_string(c.id)
    h.write_string(c.input)
    h.write_string(c.expected)
    h.write_i32(c.reference_steps.length())
    for st in c.reference_steps {
      h.write_string(st)
    }
    let keys : Array[String] = []
    for k, _ in c.meta {
      keys.push(k)
    }
    keys.sort()
    h.write_i32(keys.length())
    for k in keys {
      h.write_string(k)
      h.write_string(c.meta[k])
    }
  }
  { cases: copied, fp: h.finish(), }
}

///|
#alias("_[_]")
pub fn CaseDataset::at(
  self : CaseDataset,
  index : Int32,
) -> EvalCase raise @col.Refused {
  if index < 0 || index >= self.cases.length() {
    raise @col.Malformed(
      "case index \{index} out of bounds [0, \{self.cases.length()})",
    )
  }
  self.cases[index]
}

///|
pub fn CaseDataset::length(self : CaseDataset) -> Int32 {
  self.cases.length()
}

///|
pub fn CaseDataset::to_array(self : CaseDataset) -> Array[EvalCase] {
  self.cases.copy()
}

///|
pub fn CaseDataset::fingerprint(self : CaseDataset) -> String {
  self.fp
}

///|
/// Serialize cases as a JSON array string via `@moonjson`.
pub fn CaseDataset::to_json_string(self : CaseDataset) -> String {
  let arr : Array[@json.Json] = Array(capacity=self.cases.length())
  for c in self.cases {
    let steps = c.reference_steps.map(fn(s) { @json.Json::string(s) })
    let meta_obj : Map[String, @json.Json] = Map([])
    for k, v in c.meta {
      meta_obj[k] = @json.Json::string(v)
    }
    let obj : Map[String, @json.Json] = Map([
      ("id", @json.Json::string(c.id)),
      ("input", @json.Json::string(c.input)),
      ("expected", @json.Json::string(c.expected)),
      ("reference_steps", @json.Json::array(steps)),
      ("meta", @json.Json::object(meta_obj)),
    ])
    arr.push(@json.Json::object(obj))
  }
  @moonjson.dumps(@json.Json::array(arr))
}

///|
/// Parse cases from a JSON array string via `@moonjson`.
pub fn CaseDataset::from_json_string(
  text : StringView,
) -> CaseDataset raise @col.Refused {
  let root = @moonjson.loads(text, flavor=@moonjson.strict) catch {
    err => raise @col.Malformed("invalid case dataset json: \{err.message()}")
  }
  let items = match @moonjson.as_array(root) {
    Some(a) => a
    None => raise @col.Malformed("case dataset JSON root must be an array")
  }
  let cases : Array[EvalCase] = Array(capacity=items.length())
  for item in items {
    let id = @moonjson.require_string(item, "id") catch {
      err => raise @col.Malformed("case missing id: \{err.message()}")
    }
    let input = @moonjson.require_string(item, "input") catch {
      err => raise @col.Malformed("case missing input: \{err.message()}")
    }
    let expected = @moonjson.require_string(item, "expected") catch {
      err => raise @col.Malformed("case missing expected: \{err.message()}")
    }
    let steps : Array[String] = []
    match @moonjson.get_array(item, "reference_steps") {
      Some(arr) =>
        for s in arr {
          match @moonjson.as_string(s) {
            Some(sv) => steps.push(sv)
            None => raise @col.Malformed("reference_steps entry must be string")
          }
        }
      None => ()
    }
    let meta : Map[String, String] = Map([])
    match @moonjson.get_object(item, "meta") {
      Some(obj) =>
        for k, v in obj {
          match @moonjson.as_string(v) {
            Some(sv) => meta[k] = sv
            None => raise @col.Malformed("meta value must be string")
          }
        }
      None => ()
    }
    cases.push(EvalCase::new(id, input, expected, reference_steps=steps, meta~))
  }
  CaseDataset::new(cases)
}

///|
pub fn CaseDataset::as_dataset(self : CaseDataset) -> Dataset[EvalCase] {
  { len: self.length(), getter: index => self.at(index), fp: self.fp, }
}

///|
pub fn CaseDataset::iter(self : CaseDataset) -> Iter[EvalCase] {
  self.cases.iter()
}

///|
pub fn CaseDataset::as_iter_dataset(
  self : CaseDataset,
) -> IterDataset[EvalCase] {
  { make_iter: fn() { self.cases.iter() }, }
}
