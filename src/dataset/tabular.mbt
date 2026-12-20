///|
/// Semantic column role assignment shared across `moonml`, `moonft`, `moondl`, and `moonstat`.
#derive(Eq, Debug)
pub(all) struct ColumnRoles {
  features : Array[String]
  targets : Array[String]
  sample_weight : String?
  group_id : String?
  timestamp : String?
  survival_time : String?
  survival_event : String?
  treatment : String?
  propensity : String?
  query_id : String?
}

///|
pub fn ColumnRoles::empty() -> ColumnRoles {
  {
    features: [],
    targets: [],
    sample_weight: None,
    group_id: None,
    timestamp: None,
    survival_time: None,
    survival_event: None,
    treatment: None,
    propensity: None,
    query_id: None,
  }
}

///|
pub fn ColumnRoles::new(
  features~ : Array[String] = [],
  targets~ : Array[String] = [],
  sample_weight? : String,
  group_id? : String,
  timestamp? : String,
  survival_time? : String,
  survival_event? : String,
  treatment? : String,
  propensity? : String,
  query_id? : String,
) -> ColumnRoles {
  {
    features: features.copy(),
    targets: targets.copy(),
    sample_weight,
    group_id,
    timestamp,
    survival_time,
    survival_event,
    treatment,
    propensity,
    query_id,
  }
}

///|
fn check_role_col(
  frame : @col.DataFrame,
  name : String,
) -> Unit raise @col.Refused {
  let _ = frame.column(name)
}

///|
/// Single-table dataset pairing a column-level COW frame with validated `ColumnRoles`.
pub struct TabularDataset {
  cow : CowFrame
  roles : ColumnRoles
  policy : LoadPolicy
  fp : String
}

///|
pub fn TabularDataset::new(
  frame : @col.DataFrame,
  roles~ : ColumnRoles = ColumnRoles::empty(),
  policy~ : LoadPolicy = Eager,
) -> TabularDataset raise @col.Refused {
  for c in roles.features {
    check_role_col(frame, c)
  }
  for c in roles.targets {
    check_role_col(frame, c)
  }
  for
    opt in [
      roles.sample_weight,
      roles.group_id,
      roles.timestamp,
      roles.survival_time,
      roles.survival_event,
      roles.treatment,
      roles.propensity,
      roles.query_id,
    ] {
    match opt {
      Some(c) => check_role_col(frame, c)
      None => ()
    }
  }
  let h = Hasher::new()
  h.write_string("tabular")
  h.write_i32(frame.height())
  h.write_i32(frame.width())
  for n in frame.column_names() {
    h.write_string(n)
  }
  { cow: CowFrame::new(frame), roles, policy, fp: h.finish(), }
}

///|
pub fn TabularDataset::fork(self : TabularDataset) -> TabularDataset {
  { cow: self.cow.fork(), roles: self.roles, policy: self.policy, fp: self.fp, }
}

///|
pub fn TabularDataset::patch_cell(
  self : TabularDataset,
  col_name : String,
  row : Int32,
  value : @col.Scalar,
) -> TabularDataset raise @col.Refused {
  let next_cow = self.cow.patch_cell(col_name, row, value)
  let h = Hasher::new()
  h.write_string(self.fp)
  h.write_string(col_name)
  h.write_i32(row)
  { cow: next_cow, roles: self.roles, policy: self.policy, fp: h.finish(), }
}

///|
pub fn TabularDataset::frame(self : TabularDataset) -> @col.DataFrame {
  self.cow.to_frame()
}

///|
pub fn TabularDataset::cow_frame(self : TabularDataset) -> CowFrame {
  self.cow
}

///|
pub fn TabularDataset::roles(self : TabularDataset) -> ColumnRoles {
  self.roles
}

///|
pub fn TabularDataset::policy(self : TabularDataset) -> LoadPolicy {
  self.policy
}

///|
pub fn TabularDataset::length(self : TabularDataset) -> Int32 {
  self.cow.height()
}

///|
pub fn TabularDataset::feature_matrix(
  self : TabularDataset,
) -> @moonvec.NDArray raise @col.Refused {
  if self.roles.features.is_empty() {
    self.cow.to_frame().to_ndarray()
  } else {
    self.cow.to_frame().to_ndarray(cols=self.roles.features)
  }
}

///|
pub fn TabularDataset::target_array(
  self : TabularDataset,
) -> Array[Double] raise @col.Refused {
  if self.roles.targets.is_empty() {
    raise @col.MissingColumn("no target column declared in ColumnRoles")
  }
  let s = self.cow.to_frame().column(self.roles.targets[0])
  let n = s.len()
  let out : Array[Double] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    match s.get(i).as_f64() {
      Some(v) => out.push(v)
      None =>
        raise @col.TypeMismatch(
          "target column \"\{s.name()}\" row \{i} is not numeric",
        )
    }
  }
  out
}

///|
#alias("_[_]")
pub fn TabularDataset::row(
  self : TabularDataset,
  index : Int32,
) -> Array[@col.Scalar] raise @col.Refused {
  let df = self.cow.to_frame()
  if index < 0 || index >= df.height() {
    raise @col.Malformed("row index \{index} out of bounds [0, \{df.height()})")
  }
  let cols = df.columns()
  let out : Array[@col.Scalar] = Array(capacity=cols.length())
  for s in cols {
    out.push(s.get(index))
  }
  out
}

///|
pub fn TabularDataset::as_dataset(
  self : TabularDataset,
) -> Dataset[Array[@col.Scalar]] {
  { len: self.length(), getter: index => self.row(index), fp: self.fp, }
}
