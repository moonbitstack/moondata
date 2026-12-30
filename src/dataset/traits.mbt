///|
/// Random-access dataset carrier shared across tabular, graph, RL, and eval pipelines.
/// Construct custom datasets via `Dataset::new(len, get_fn, fingerprint?=...)` or convert
/// any built-in carrier (`ArrayDataset`, `StorageDataset`, `CowDataset`, `SubsetDataset`,
/// `TabularDataset`, `ShardedDataset`, `TrajectoryDataset`, `CaseDataset`) via `.as_dataset()`.
pub struct Dataset[T] {
  len : Int32
  getter : (Int32) -> T raise @col.Refused
  fp : String
}

///|
pub fn[T] Dataset::new(
  len : Int32,
  getter : (Int32) -> T raise @col.Refused,
  fingerprint? : String,
) -> Dataset[T] raise @col.Refused {
  if len < 0 {
    raise @col.Malformed("dataset length must be non-negative, got \{len}")
  }
  let fp = match fingerprint {
    Some(s) => s
    None => {
      let h = Hasher::new()
      h.write_string("custom")
      h.write_i32(len)
      h.finish()
    }
  }
  { len, getter, fp, }
}

///|
pub fn[T] Dataset::length(self : Dataset[T]) -> Int32 {
  self.len
}

///|
#alias("_[_]")
pub fn[T] Dataset::get(
  self : Dataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.len {
    raise @col.Malformed(
      "dataset index \{index} out of bounds [0, \{self.len})",
    )
  }
  (self.getter)(index)
}

///|
pub fn[T] Dataset::fingerprint(self : Dataset[T]) -> String {
  self.fp
}

///|
/// Lazy streaming dataset carrier for unbounded or single-pass sources.
pub struct IterDataset[T] {
  make_iter : () -> Iter[T]
}

///|
pub fn[T] IterDataset::new(make_iter : () -> Iter[T]) -> IterDataset[T] {
  { make_iter, }
}

///|
pub fn[T] IterDataset::iter(self : IterDataset[T]) -> Iter[T] {
  (self.make_iter)()
}

///|
/// Deterministic 64-bit FNV-1a hash formatted as 16 lowercase hex digits.
pub(all) struct Hasher {
  mut state : UInt64
}

///|
pub fn Hasher::new() -> Hasher {
  { state: 14695981039346656037UL, }
}

///|
pub fn Hasher::write_byte(self : Hasher, b : Byte) -> Unit {
  self.state = (self.state ^ b.to_int().to_uint64()) * 1099511628211UL
}

///|
pub fn Hasher::write_i64(self : Hasher, v : Int64) -> Unit {
  let u = v.reinterpret_as_uint64()
  for i = 0; i < 8; i = i + 1 {
    self.write_byte(((u >> (i * 8)) & 0xffUL).to_byte())
  }
}

///|
pub fn Hasher::write_i32(self : Hasher, v : Int32) -> Unit {
  self.write_i64(v.to_int64())
}

///|
pub fn Hasher::write_string(self : Hasher, s : String) -> Unit {
  self.write_i32(s.length())
  for c in s {
    self.write_i32(c.to_int())
  }
}

///|
pub fn Hasher::finish(self : Hasher) -> String {
  let digits = "0123456789abcdef"
  let buf = StringBuilder()
  for i = 15; i >= 0; i = i - 1 {
    let nib = ((self.state >> (i * 4)) & 0xfUL).to_int()
    buf.write_char(digits.get_char(nib).unwrap())
  }
  buf.to_string()
}

///|
/// Eager in-memory array-backed dataset.
pub struct ArrayDataset[T] {
  items : Array[T]
  fp : String
}

///|
pub fn[T] ArrayDataset::new(
  items : Array[T],
  fingerprint? : String,
) -> ArrayDataset[T] {
  let copied = items.copy()
  let fp = match fingerprint {
    Some(s) => s
    None => {
      let h = Hasher::new()
      h.write_string("array")
      h.write_i32(copied.length())
      h.finish()
    }
  }
  { items: copied, fp, }
}

///|
#alias("_[_]")
pub fn[T] ArrayDataset::at(
  self : ArrayDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.items.length() {
    raise @col.Malformed(
      "dataset index \{index} out of bounds [0, \{self.items.length()})",
    )
  }
  self.items[index]
}

///|
pub fn[T] ArrayDataset::length(self : ArrayDataset[T]) -> Int32 {
  self.items.length()
}

///|
pub fn[T] ArrayDataset::fingerprint(self : ArrayDataset[T]) -> String {
  self.fp
}

///|
pub fn[T] ArrayDataset::to_array(self : ArrayDataset[T]) -> Array[T] {
  self.items.copy()
}

///|
pub fn[T] ArrayDataset::iter(self : ArrayDataset[T]) -> Iter[T] {
  self.items.iter()
}

///|
pub fn[T] ArrayDataset::as_dataset(self : ArrayDataset[T]) -> Dataset[T] {
  { len: self.items.length(), getter: i => self.at(i), fp: self.fp, }
}

///|
pub fn[T] ArrayDataset::as_iter_dataset(
  self : ArrayDataset[T],
) -> IterDataset[T] {
  { make_iter: fn() { self.items.iter() }, }
}

///|
/// Zero-copy index-mapped view over any `Dataset[T]`.
pub struct SubsetDataset[T] {
  base : Dataset[T]
  indices : Array[Int32]
  fp : String
}

///|
pub fn[T] SubsetDataset::new(
  base : Dataset[T],
  indices : Array[Int32],
) -> SubsetDataset[T] raise @col.Refused {
  let n = base.length()
  let h = Hasher::new()
  h.write_string("subset")
  h.write_string(base.fingerprint())
  h.write_i32(indices.length())
  for idx in indices {
    if idx < 0 || idx >= n {
      raise @col.Malformed("subset index \{idx} out of bounds [0, \{n})")
    }
    h.write_i32(idx)
  }
  { base, indices: indices.copy(), fp: h.finish(), }
}

///|
#alias("_[_]")
pub fn[T] SubsetDataset::at(
  self : SubsetDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.indices.length() {
    raise @col.Malformed(
      "subset position \{index} out of bounds [0, \{self.indices.length()})",
    )
  }
  self.base.get(self.indices[index])
}

///|
#alias("_[_:_]")
pub fn[T] SubsetDataset::slice(
  self : SubsetDataset[T],
  start~ : Int32 = 0,
  end? : Int32,
) -> SubsetDataset[T] raise @col.Refused {
  let n = self.indices.length()
  let hi = match end {
    Some(e) => if e > n { n } else { e }
    None => n
  }
  let lo = if start < 0 { 0 } else { start }
  if lo > hi {
    raise @col.Malformed("invalid subset slice range [\{lo}, \{hi})")
  }
  let sub : Array[Int32] = Array(capacity=hi - lo)
  for i = lo; i < hi; i = i + 1 {
    sub.push(self.indices[i])
  }
  SubsetDataset::new(self.base, sub)
}

///|
pub fn[T] SubsetDataset::indices(self : SubsetDataset[T]) -> Array[Int32] {
  self.indices.copy()
}

///|
pub fn[T] SubsetDataset::length(self : SubsetDataset[T]) -> Int32 {
  self.indices.length()
}

///|
pub fn[T] SubsetDataset::fingerprint(self : SubsetDataset[T]) -> String {
  self.fp
}

///|
pub fn[T] SubsetDataset::as_dataset(self : SubsetDataset[T]) -> Dataset[T] {
  { len: self.indices.length(), getter: i => self.at(i), fp: self.fp, }
}

///|
/// Unified four-state dataset memory lifecycle (`Eager` / `Lazy` / `Ephemeral` / `Cow`).
#derive(Eq, Debug)
pub(all) enum DatasetMode {
  Eager
  Lazy(cache_limit~ : Int32)
  Ephemeral
  Cow
}
