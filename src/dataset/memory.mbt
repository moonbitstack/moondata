///|
/// Memory residency policy for datasets:
/// - `Eager`: materialize every element at construction time.
/// - `Lazy(cache_limit~)`: load on first access and cache up to `cache_limit` items (`0` = unbounded).
/// - `OnDemand`: load only for the active call and retain zero cached elements afterwards.
#derive(Eq, Debug)
pub(all) enum LoadPolicy {
  Eager
  Lazy(cache_limit~ : Int32)
  OnDemand
}

///|
/// Dataset wrapper enforcing `Eager`, `Lazy`, or `OnDemand` loading with scoped `defer` release.
pub struct StorageDataset[T] {
  len : Int32
  policy : LoadPolicy
  loader : (Int32) -> T raise @col.Refused
  eager_items : Array[T]?
  cache : Map[Int32, T]
  cache_order : Array[Int32]
  mut loads : Int32
  fp : String
}

///|
pub fn[T] StorageDataset::new(
  len : Int32,
  loader : (Int32) -> T raise @col.Refused,
  policy~ : LoadPolicy = Lazy(cache_limit=0),
  fingerprint? : String,
) -> StorageDataset[T] raise @col.Refused {
  if len < 0 {
    raise @col.Malformed("dataset length must be non-negative, got \{len}")
  }
  match policy {
    Lazy(cache_limit~) =>
      if cache_limit < 0 {
        raise @col.Malformed(
          "cache_limit must be non-negative, got \{cache_limit}",
        )
      }
    _ => ()
  }
  let mut loads = 0
  let eager_items : Array[T]? = match policy {
    Eager => {
      let arr : Array[T] = Array(capacity=len)
      for i = 0; i < len; i = i + 1 {
        arr.push(loader(i))
        loads = loads + 1
      }
      Some(arr)
    }
    _ => None
  }
  let fp = match fingerprint {
    Some(s) => s
    None => {
      let h = Hasher::new()
      h.write_string("storage")
      h.write_i32(len)
      h.finish()
    }
  }
  {
    len,
    policy,
    loader,
    eager_items,
    cache: Map([]),
    cache_order: [],
    loads,
    fp,
  }
}

///|
pub fn[T] StorageDataset::policy(self : StorageDataset[T]) -> LoadPolicy {
  self.policy
}

///|
pub fn[T] StorageDataset::length(self : StorageDataset[T]) -> Int32 {
  self.len
}

///|
pub fn[T] StorageDataset::load_count(self : StorageDataset[T]) -> Int32 {
  self.loads
}

///|
pub fn[T] StorageDataset::cached_count(self : StorageDataset[T]) -> Int32 {
  match self.eager_items {
    Some(arr) => arr.length()
    None => self.cache.length()
  }
}

///|
fn[T] StorageDataset::touch_lru(self : StorageDataset[T], idx : Int32) -> Unit {
  let mut found = -1
  for i = 0; i < self.cache_order.length(); i = i + 1 {
    if self.cache_order[i] == idx {
      found = i
      break
    }
  }
  if found >= 0 {
    let _ = self.cache_order.remove(found)
  }
  self.cache_order.push(idx)
}

///|
fn[T] StorageDataset::load_uncached(
  self : StorageDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.len {
    raise @col.Malformed(
      "storage dataset index \{index} out of bounds [0, \{self.len})",
    )
  }
  self.loads = self.loads + 1
  (self.loader)(index)
}

///|
#alias("_[_]")
pub fn[T] StorageDataset::at(
  self : StorageDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  if index < 0 || index >= self.len {
    raise @col.Malformed(
      "storage dataset index \{index} out of bounds [0, \{self.len})",
    )
  }
  match self.policy {
    Eager =>
      match self.eager_items {
        Some(arr) => arr[index]
        None => self.load_uncached(index)
      }
    OnDemand => self.load_uncached(index)
    Lazy(cache_limit~) =>
      match self.cache.get(index) {
        Some(val) => {
          if cache_limit > 0 {
            self.touch_lru(index)
          }
          val
        }
        None => {
          let val = self.load_uncached(index)
          if cache_limit > 0 {
            while self.cache.length() >= cache_limit &&
                  !self.cache_order.is_empty() {
              let oldest = self.cache_order.remove(0)
              self.cache.remove(oldest)
            }
            self.cache[index] = val
            self.cache_order.push(index)
          } else {
            self.cache[index] = val
            self.cache_order.push(index)
          }
          val
        }
      }
  }
}

///|
/// Load one item for the scope of `f`, clearing the transient holder via `defer` even on error.
pub fn[T, R] StorageDataset::with_item(
  self : StorageDataset[T],
  index : Int32,
  f : (T) -> R raise @col.Refused,
) -> R raise @col.Refused {
  let slot : Array[T] = [self.at(index)]
  defer slot.clear()
  f(slot[0])
}

///|
/// Load a batch for the scope of `f`, clearing the transient batch buffer via `defer` even on error.
pub fn[T, R] StorageDataset::with_batch(
  self : StorageDataset[T],
  indices : ArrayView[Int32],
  f : (Array[T]) -> R raise @col.Refused,
) -> R raise @col.Refused {
  let batch : Array[T] = Array(capacity=indices.length())
  defer batch.clear()
  for idx in indices {
    batch.push(self.at(idx))
  }
  f(batch)
}

///|
/// Drop all lazily cached entries immediately to reclaim memory.
pub fn[T] StorageDataset::evict_cache(self : StorageDataset[T]) -> Unit {
  self.cache.clear()
  self.cache_order.clear()
}

///|
/// Materialize all items into an eager `ArrayDataset[T]`.
pub fn[T] StorageDataset::materialize(
  self : StorageDataset[T],
) -> ArrayDataset[T] raise @col.Refused {
  let out : Array[T] = Array(capacity=self.len)
  for i = 0; i < self.len; i = i + 1 {
    out.push(self.at(i))
  }
  ArrayDataset::new(out, fingerprint=self.fp)
}

///|
/// Re-wrap the same underlying loader under a bounded or unbounded `Lazy` policy.
pub fn[T] StorageDataset::to_lazy(
  self : StorageDataset[T],
  cache_limit~ : Int32 = 0,
) -> StorageDataset[T] raise @col.Refused {
  StorageDataset::new(
    self.len,
    self.loader,
    policy=Lazy(cache_limit~),
    fingerprint=self.fp,
  )
}

///|
/// Re-wrap the same underlying loader under zero-retention `OnDemand` policy.
pub fn[T] StorageDataset::to_ondemand(
  self : StorageDataset[T],
) -> StorageDataset[T] raise @col.Refused {
  StorageDataset::new(
    self.len,
    self.loader,
    policy=OnDemand,
    fingerprint=self.fp,
  )
}

///|
pub fn[T] StorageDataset::fingerprint(self : StorageDataset[T]) -> String {
  self.fp
}

///|
pub fn[T] StorageDataset::as_dataset(self : StorageDataset[T]) -> Dataset[T] {
  { len: self.length(), getter: i => self.at(i), fp: self.fingerprint(), }
}

///|
/// Convert a 4-state `DatasetMode` to its backing `LoadPolicy`.
pub fn DatasetMode::to_policy(self : DatasetMode) -> LoadPolicy {
  match self {
    Eager => Eager
    Lazy(cache_limit~) => Lazy(cache_limit~)
    Ephemeral | Cow => OnDemand
  }
}

///|
pub impl[T] @moonsync.Closable for StorageDataset[T] with fn close_sync(self) {
  self.cache.clear()
  self.cache_order.clear()
}
