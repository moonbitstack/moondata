///|
/// Copy-on-Write dataset wrapper with sparse override overlay and O(1) `fork()`.
pub struct CowDataset[T] {
  base : Dataset[T]
  overrides : Map[Int32, T]
  mut shared : Bool
  mut epoch : Int32
}

///|
pub fn[T] CowDataset::new(base : Dataset[T]) -> CowDataset[T] {
  { base, overrides: Map([]), shared: false, epoch: 0, }
}

///|
/// Create an independent branch sharing `base` in O(1); copies only existing sparse overrides.
pub fn[T] CowDataset::fork(self : CowDataset[T]) -> CowDataset[T] {
  self.shared = true
  let child_overrides : Map[Int32, T] = Map([])
  for k, v in self.overrides {
    child_overrides[k] = v
  }
  {
    base: self.base,
    overrides: child_overrides,
    shared: true,
    epoch: self.epoch,
  }
}

///|
pub fn[T] CowDataset::is_shared(self : CowDataset[T]) -> Bool {
  self.shared
}

///|
pub fn[T] CowDataset::cow_dirty_count(self : CowDataset[T]) -> Int32 {
  self.overrides.length()
}

///|
pub fn[T] CowDataset::length(self : CowDataset[T]) -> Int32 {
  self.base.length()
}

///|
#alias("_[_]")
pub fn[T] CowDataset::at(
  self : CowDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.base.length() {
    raise @col.Malformed(
      "cow dataset index \{index} out of bounds [0, \{self.base.length()})",
    )
  }
  match self.overrides.get(index) {
    Some(v) => v
    None => self.base.get(index)
  }
}

///|
/// Write into the sparse overlay without mutating `base` or any forked branch.
pub fn[T] CowDataset::patch(
  self : CowDataset[T],
  index : Int32,
  value : T,
) -> Unit raise @col.Refused {
  if index < 0 || index >= self.base.length() {
    raise @col.Malformed(
      "cow dataset index \{index} out of bounds [0, \{self.base.length()})",
    )
  }
  self.overrides[index] = value
  self.epoch = self.epoch + 1
}

///|
/// Subscript assignment writing into the sparse overlay (aborts on out-of-bounds index).
#alias("_[_]=_")
pub fn[T] CowDataset::set_at(
  self : CowDataset[T],
  index : Int32,
  value : T,
) -> Unit {
  if index < 0 || index >= self.base.length() {
    abort("cow dataset index \{index} out of bounds [0, \{self.base.length()})")
  }
  self.overrides[index] = value
  self.epoch = self.epoch + 1
}

///|
/// Flatten base + sparse overrides into a fresh standalone eager `ArrayDataset[T]`.
pub fn[T] CowDataset::compact(
  self : CowDataset[T],
) -> ArrayDataset[T] raise @col.Refused {
  let n = self.base.length()
  let out : Array[T] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    out.push(self.at(i))
  }
  ArrayDataset::new(out, fingerprint=self.fingerprint())
}

///|
pub fn[T] CowDataset::fingerprint(self : CowDataset[T]) -> String {
  let h = Hasher::new()
  h.write_string("cow")
  h.write_string(self.base.fingerprint())
  h.write_i32(self.overrides.length())
  h.write_i32(self.epoch)
  h.finish()
}

///|
pub fn[T] CowDataset::as_dataset(self : CowDataset[T]) -> Dataset[T] {
  { len: self.length(), getter: i => self.at(i), fp: self.fingerprint(), }
}

///|
/// Column-level Copy-on-Write wrapper over `@col.DataFrame`.
/// Untouched columns are shared zero-copy across forks; writes clone only the modified `Series`.
pub struct CowFrame {
  frame : @col.DataFrame
  dirty : Map[String, Bool]
  shared : Bool
}

///|
pub fn CowFrame::new(frame : @col.DataFrame) -> CowFrame {
  { frame, dirty: Map([]), shared: false, }
}

///|
/// Fork a column-level COW view in O(1); unmodified `Series` stay shared until replaced.
pub fn CowFrame::fork(self : CowFrame) -> CowFrame {
  let d : Map[String, Bool] = Map([])
  for k, v in self.dirty {
    d[k] = v
  }
  { frame: self.frame, dirty: d, shared: true, }
}

///|
pub fn CowFrame::is_shared(self : CowFrame) -> Bool {
  self.shared
}

///|
pub fn CowFrame::dirty_columns(self : CowFrame) -> Array[String] {
  let out : Array[String] = []
  for k, v in self.dirty {
    if v {
      out.push(k)
    }
  }
  out.sort()
  out
}

///|
/// Replace or append a single column, sharing all other columns zero-copy.
pub fn CowFrame::with_column(
  self : CowFrame,
  series : @col.Series,
) -> CowFrame raise @col.Refused {
  let next = self.frame.with_column(series)
  let d : Map[String, Bool] = Map([])
  for k, v in self.dirty {
    d[k] = v
  }
  d[series.name()] = true
  { frame: next, dirty: d, shared: self.shared, }
}

///|
/// Update a single cell by cloning ONLY its owning column `Series`.
pub fn CowFrame::patch_cell(
  self : CowFrame,
  col_name : String,
  row : Int32,
  value : @col.Scalar,
) -> CowFrame raise @col.Refused {
  let orig = self.frame.column(col_name)
  let n = orig.len()
  if row < 0 || row >= n {
    raise @col.Malformed(
      "row index \{row} out of bounds [0, \{n}) for column \"\{col_name}\"",
    )
  }
  let vals : Array[@col.Scalar] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    if i == row {
      vals.push(value)
    } else {
      vals.push(orig.get(i))
    }
  }
  let updated = @col.Series::from_scalars(col_name, orig.dtype(), vals)
  self.with_column(updated)
}

///|
pub fn CowFrame::to_frame(self : CowFrame) -> @col.DataFrame {
  self.frame
}

///|
pub fn CowFrame::height(self : CowFrame) -> Int32 {
  self.frame.height()
}

///|
pub fn CowFrame::width(self : CowFrame) -> Int32 {
  self.frame.width()
}
