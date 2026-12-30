///|
/// Zero-AD batch frame transformation contract implemented by `moonft` and `moonml` `FittedRecipe`.
pub(open) trait FrameTransform {
  fn transform_frame(Self, @col.DataFrame) -> @col.DataFrame raise @col.Refused
}

///|
/// Open batch collation carrier mapping a slice of raw items into a domain batch `B`.
pub struct Collate[T, B] {
  collate_fn : (Array[T]) -> B raise @col.Refused
}

///|
/// Construct a `Collate` carrier from a batching function.
pub fn[T, B] Collate::new(
  collate_fn : (Array[T]) -> B raise @col.Refused,
) -> Collate[T, B] {
  { collate_fn, }
}

///|
/// Invoke the collator on a batch of items.
pub fn[T, B] Collate::collate(
  self : Collate[T, B],
  items : Array[T],
) -> B raise @col.Refused {
  (self.collate_fn)(items)
}

///|
/// Default identity collator returning a fresh batch array copy.
pub fn[T] identity_collate() -> Collate[T, Array[T]] {
  { collate_fn: fn(items) { items.copy() }, }
}

///|
/// Byte-budget backpressure controller limiting buffered pipeline memory (`Ray Data`-style).
#derive(Eq, Debug)
pub(all) struct PipeBudget {
  max_bytes : Int64
  mut used_bytes : Int64
}

///|
/// Construct a `PipeBudget` allowing at most `max_bytes` buffered bytes.
pub fn PipeBudget::new(max_bytes : Int64) -> PipeBudget raise @col.Refused {
  if max_bytes < 1L {
    raise @col.Malformed("PipeBudget requires max_bytes >= 1")
  }
  { max_bytes, used_bytes: 0L, }
}

///|
/// Reserve `bytes` if within budget, returning `true` when granted.
pub fn PipeBudget::try_reserve(self : PipeBudget, bytes : Int64) -> Bool {
  if bytes < 0L {
    return false
  }
  if self.used_bytes + bytes > self.max_bytes {
    false
  } else {
    self.used_bytes = self.used_bytes + bytes
    true
  }
}

///|
/// Release `bytes` back to the budget, clamping at zero.
pub fn PipeBudget::release(self : PipeBudget, bytes : Int64) -> Unit {
  if bytes <= 0L {
    return
  }
  let next = self.used_bytes - bytes
  self.used_bytes = if next < 0L { 0L } else { next }
}

///|
/// Lazy composable `|>` transformation pipeline over any dataset or iterator.
/// Supports bounded `cache(limit~)` and zero-retention `ephemeral()` immediate release.
pub struct DataPipe[T] {
  pull : () -> Array[T] raise @col.Refused
  mut cached : Array[T]?
  cache_limit : Int32
  is_ephemeral : Bool
}

///|
/// Construct a `DataPipe` pulling from a random-access `Dataset`.
pub fn[T] DataPipe::from_dataset(ds : @dataset.Dataset[T]) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    let n = ds.length()
    let out : Array[T] = Array(capacity=n)
    for i = 0; i < n; i = i + 1 {
      out.push(ds.get(i))
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: false, }
}

///|
/// Construct a `DataPipe` from an iterator.
pub fn[T] DataPipe::from_iter(items : Iter[T]) -> DataPipe[T] {
  let raw = items.collect()
  {
    pull: fn() { raw.copy() },
    cached: None,
    cache_limit: -1,
    is_ephemeral: false,
  }
}

///|
/// Construct a `DataPipe` from an in-memory array snapshot.
pub fn[T] DataPipe::from_array(items : Array[T]) -> DataPipe[T] {
  let raw = items.copy()
  {
    pull: fn() { raw.copy() },
    cached: None,
    cache_limit: -1,
    is_ephemeral: false,
  }
}

///|
fn[T] DataPipe::materialize_raw(
  self : DataPipe[T],
) -> Array[T] raise @col.Refused {
  if self.is_ephemeral {
    return (self.pull)()
  }
  match self.cached {
    Some(c) => c.copy()
    None => {
      let data = (self.pull)()
      if self.cache_limit == 0 {
        self.cached = Some(data.copy())
      } else if self.cache_limit > 0 {
        let cap = if data.length() < self.cache_limit {
          data.length()
        } else {
          self.cache_limit
        }
        let kept : Array[T] = Array(capacity=cap)
        for i = 0; i < cap; i = i + 1 {
          kept.push(data[i])
        }
        self.cached = Some(kept)
      }
      data
    }
  }
}

///|
/// Enable lazy memoization of pipeline output up to `limit` items (`0` = unbounded).
pub fn[T] DataPipe::cache(
  self : DataPipe[T],
  limit~ : Int32 = 0,
) -> DataPipe[T] {
  {
    pull: self.pull,
    cached: self.cached,
    cache_limit: limit,
    is_ephemeral: false,
  }
}

///|
/// Disable retention so items are released immediately after consumption.
pub fn[T] DataPipe::ephemeral(self : DataPipe[T]) -> DataPipe[T] {
  { pull: self.pull, cached: None, cache_limit: -1, is_ephemeral: true, }
}

///|
/// Release any cached pipeline output immediately.
pub fn[T] DataPipe::evict(self : DataPipe[T]) -> Unit {
  self.cached = None
}

///|
/// Materialize all items produced by the pipeline.
pub fn[T] DataPipe::collect(self : DataPipe[T]) -> Array[T] raise @col.Refused {
  self.materialize_raw()
}
