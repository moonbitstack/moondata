///|
/// Single column validation violation collected by `DataSchema::validate`.
#derive(Eq, Debug)
pub(all) struct ValidationIssue {
  column : String
  check : String
  row : Int32?
  value : String
  message : String
}

///|
/// Aggregated result of validating a `DataFrame` against a `DataSchema`.
#derive(Eq, Debug)
pub(all) struct ValidationReport {
  issues : Array[ValidationIssue]
}

///|
/// True when no validation violations were found.
pub fn ValidationReport::is_ok(self : ValidationReport) -> Bool {
  self.issues.is_empty()
}

///|
/// Total number of violations collected.
pub fn ValidationReport::len(self : ValidationReport) -> Int32 {
  self.issues.length()
}

///|
/// Open column-level data quality check contract (Pandera-style).
pub(open) trait ColumnCheck {
  fn name(Self) -> String
  fn check(Self, Series) -> Array[ValidationIssue]
}

///|
/// Built-in numeric range check requiring `min <= x <= max` on non-null rows.
pub struct RangeCheck {
  min : Double
  max : Double
}

///|
/// Construct a numeric range check `[min, max]`.
pub fn RangeCheck::new(min : Double, max : Double) -> RangeCheck {
  { min, max, }
}

///|
pub impl ColumnCheck for RangeCheck with fn name(_self) {
  "in_range"
}

///|
pub impl ColumnCheck for RangeCheck with fn check(self, s : Series) {
  let out : Array[ValidationIssue] = []
  for i = 0; i < s.len(); i = i + 1 {
    if s.is_null(i) {
      continue
    }
    let sc = s.get(i)
    match sc.as_f64() {
      Some(v) =>
        if v < self.min || v > self.max || v.is_nan() {
          out.push({
            column: s.name(),
            check: "in_range",
            row: Some(i),
            value: sc.to_display(),
            message: "value \{v} outside [\{self.min}, \{self.max}]",
          })
        }
      None =>
        out.push({
          column: s.name(),
          check: "in_range",
          row: Some(i),
          value: sc.to_display(),
          message: "non-numeric value in range check",
        })
    }
  }
  out
}

///|
/// Built-in uniqueness check flagging duplicate non-null values.
pub struct UniqueCheck {}

///|
/// Construct a uniqueness check.
pub fn UniqueCheck::new() -> UniqueCheck {
  UniqueCheck::{ }
}

///|
pub impl ColumnCheck for UniqueCheck with fn name(_self) {
  "is_unique"
}

///|
pub impl ColumnCheck for UniqueCheck with fn check(_self, s : Series) {
  let seen : Map[String, Int32] = Map([])
  let out : Array[ValidationIssue] = []
  for i = 0; i < s.len(); i = i + 1 {
    if s.is_null(i) {
      continue
    }
    let k = s.get(i).to_display()
    match seen.get(k) {
      Some(prev) =>
        out.push({
          column: s.name(),
          check: "is_unique",
          row: Some(i),
          value: k,
          message: "duplicate of row \{prev}",
        })
      None => seen[k] = i
    }
  }
  out
}

///|
/// Built-in monotonicity check (non-decreasing when `ascending=true`).
pub struct MonotonicCheck {
  ascending : Bool
}

///|
/// Construct a monotonicity check.
pub fn MonotonicCheck::new(ascending~ : Bool = true) -> MonotonicCheck {
  { ascending, }
}

///|
pub impl ColumnCheck for MonotonicCheck with fn name(_self) {
  "is_monotonic"
}

///|
pub impl ColumnCheck for MonotonicCheck with fn check(self, s : Series) {
  let out : Array[ValidationIssue] = []
  let mut prev : Scalar? = None
  for i = 0; i < s.len(); i = i + 1 {
    if s.is_null(i) {
      continue
    }
    let cur = s.get(i)
    match prev {
      Some(p) => {
        let cmp = cur.compare(p)
        let bad = if self.ascending { cmp < 0 } else { cmp > 0 }
        if bad {
          out.push({
            column: s.name(),
            check: "is_monotonic",
            row: Some(i),
            value: cur.to_display(),
            message: "violates monotonicity against \{p.to_display()}",
          })
        }
      }
      None => ()
    }
    prev = Some(cur)
  }
  out
}

///|
/// Built-in null-ratio ceiling check.
pub struct NullRatioCheck {
  max_ratio : Double
}

///|
/// Construct a null-ratio check enforcing `null_count / len <= max_ratio`.
pub fn NullRatioCheck::new(max_ratio : Double) -> NullRatioCheck {
  { max_ratio, }
}

///|
pub impl ColumnCheck for NullRatioCheck with fn name(_self) {
  "max_null_ratio"
}

///|
pub impl ColumnCheck for NullRatioCheck with fn check(self, s : Series) {
  if s.len() == 0 {
    return []
  }
  let ratio = s.null_count().to_double() / s.len().to_double()
  if ratio > self.max_ratio {
    [
      {
        column: s.name(),
        check: "max_null_ratio",
        row: None,
        value: "\{ratio}",
        message: "null ratio \{ratio} exceeds max \{self.max_ratio}",
      },
    ]
  } else {
    []
  }
}

///|
/// Built-in allowed-set membership check.
pub struct InSetCheck {
  allowed : Array[String]
}

///|
/// Construct a membership check allowing only string representations in `allowed`.
pub fn InSetCheck::new(allowed : Array[String]) -> InSetCheck {
  { allowed: allowed.copy(), }
}

///|
pub impl ColumnCheck for InSetCheck with fn name(_self) {
  "in_set"
}

///|
pub impl ColumnCheck for InSetCheck with fn check(self, s : Series) {
  let set : Map[String, Bool] = Map([])
  for v in self.allowed {
    set[v] = true
  }
  let out : Array[ValidationIssue] = []
  for i = 0; i < s.len(); i = i + 1 {
    if s.is_null(i) {
      continue
    }
    let txt = s.get(i).to_display()
    if !set.contains(txt) {
      out.push({
        column: s.name(),
        check: "in_set",
        row: Some(i),
        value: txt,
        message: "value not in allowed set",
      })
    }
  }
  out
}

///|
/// Built-in non-null assertion check.
pub struct NotNullCheck {}

///|
/// Construct a non-null check.
pub fn NotNullCheck::new() -> NotNullCheck {
  NotNullCheck::{ }
}

///|
pub impl ColumnCheck for NotNullCheck with fn name(_self) {
  "not_null"
}

///|
pub impl ColumnCheck for NotNullCheck with fn check(_self, s : Series) {
  let out : Array[ValidationIssue] = []
  for i = 0; i < s.len(); i = i + 1 {
    if s.is_null(i) {
      out.push({
        column: s.name(),
        check: "not_null",
        row: Some(i),
        value: "null",
        message: "unexpected null value",
      })
    }
  }
  out
}

///|
/// Column contract pairing schema field metadata with declarative quality checks.
pub struct ColumnRule {
  field : Field
  checks : Array[&ColumnCheck]
}

///|
/// Declarative DataFrame quality schema (`Pandera`-style) composing field types,
/// nullability, and arbitrary `&ColumnCheck` rules.
pub struct DataSchema {
  rules : Array[ColumnRule]
}

///|
/// Construct a `DataSchema` from a base `Schema` with no extra checks.
pub fn DataSchema::from_schema(schema : Schema) -> DataSchema {
  { rules: schema.fields.map(fn(f) { { field: f, checks: [], } }), }
}

///|
/// Construct a `DataSchema` from a `@moonmodel.Model`.
pub fn DataSchema::from_model(
  model : @moonmodel.Model,
) -> DataSchema raise Refused {
  DataSchema::from_schema(Schema::from_model(model))
}

///|
/// Attach a `&ColumnCheck` rule to a named column (creating an optional rule if absent).
pub fn DataSchema::with_check(
  self : DataSchema,
  column : String,
  check : &ColumnCheck,
) -> DataSchema {
  let next : Array[ColumnRule] = []
  let mut found = false
  for r in self.rules {
    if r.field.name == column {
      found = true
      let cs = r.checks.copy()
      cs.push(check)
      next.push({ field: r.field, checks: cs, })
    } else {
      next.push({ field: r.field, checks: r.checks.copy(), })
    }
  }
  if !found {
    next.push({ field: Field::new(column, DType::Str), checks: [check], })
  }
  { rules: next, }
}

///|
/// Validate `df` against all field and column checks.
/// When `lazy=true`, collects every violation; when `lazy=false`, returns after the first violation.
pub fn DataSchema::validate(
  self : DataSchema,
  df : DataFrame,
  collect_all~ : Bool = true,
) -> ValidationReport {
  let issues : Array[ValidationIssue] = []
  for rule in self.rules {
    let col = df.column(rule.field.name) catch {
      _ => {
        issues.push({
          column: rule.field.name,
          check: "exists",
          row: None,
          value: "",
          message: "required column missing",
        })
        if !collect_all {
          return { issues, }
        }
        continue
      }
    }
    if col.dtype() != rule.field.dtype {
      issues.push({
        column: rule.field.name,
        check: "dtype",
        row: None,
        value: col.dtype().label(),
        message: "expected \{rule.field.dtype.label()}, got \{col.dtype().label()}",
      })
      if !collect_all {
        return { issues, }
      }
    }
    if !rule.field.nullable && col.null_count() > 0 {
      issues.push({
        column: rule.field.name,
        check: "not_null",
        row: None,
        value: "\{col.null_count()}",
        message: "non-nullable column contains \{col.null_count()} nulls",
      })
      if !collect_all {
        return { issues, }
      }
    }
    for chk in rule.checks {
      let found = chk.check(col)
      for iss in found {
        issues.push(iss)
        if !collect_all {
          return { issues, }
        }
      }
    }
  }
  { issues, }
}
