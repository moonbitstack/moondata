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
pub fn[T, B] Collate::new(
  collate_fn : (Array[T]) -> B raise @col.Refused,
) -> Collate[T, B] {
  { collate_fn, }
}

///|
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
/// Lazy composable `|>` transformation pipeline over any dataset or iterator.
/// Supports bounded `cache(limit~)` and zero-retention `ephemeral()` immediate release.
pub struct DataPipe[T] {
  pull : () -> Array[T] raise @col.Refused
  mut cached : Array[T]?
  cache_limit : Int32
  is_ephemeral : Bool
}

///|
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
pub fn[T, U] DataPipe::map(
  self : DataPipe[T],
  f : (T) -> U raise @col.Refused,
) -> DataPipe[U] {
  let pull = fn() -> Array[U] raise @col.Refused {
    let xs = self.materialize_raw()
    let out : Array[U] = Array(capacity=xs.length())
    for x in xs {
      out.push(f(x))
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
pub fn[T] DataPipe::filter(
  self : DataPipe[T],
  pred : (T) -> Bool raise @col.Refused,
) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    let xs = self.materialize_raw()
    let out : Array[T] = []
    for x in xs {
      if pred(x) {
        out.push(x)
      }
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
pub fn[T, U] DataPipe::flat_map(
  self : DataPipe[T],
  f : (T) -> Array[U] raise @col.Refused,
) -> DataPipe[U] {
  let pull = fn() -> Array[U] raise @col.Refused {
    let xs = self.materialize_raw()
    let out : Array[U] = []
    for x in xs {
      for y in f(x) {
        out.push(y)
      }
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
pub fn[T] DataPipe::take(self : DataPipe[T], count : Int32) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    if count <= 0 {
      return []
    }
    let xs = self.materialize_raw()
    let lim = if count < xs.length() { count } else { xs.length() }
    let out : Array[T] = Array(capacity=lim)
    for i = 0; i < lim; i = i + 1 {
      out.push(xs[i])
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
pub fn[T] DataPipe::skip(self : DataPipe[T], count : Int32) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    let xs = self.materialize_raw()
    let start = if count < 0 { 0 } else { count }
    if start >= xs.length() {
      return []
    }
    let out : Array[T] = Array(capacity=xs.length() - start)
    for i = start; i < xs.length(); i = i + 1 {
      out.push(xs[i])
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
/// Sliding window over pipe items with configurable `size` and `stride`.
pub fn[T] DataPipe::window(
  self : DataPipe[T],
  size~ : Int32,
  stride~ : Int32 = 1,
) -> DataPipe[Array[T]] {
  let pull = fn() -> Array[Array[T]] raise @col.Refused {
    if size <= 0 || stride <= 0 {
      raise @col.Malformed("window size and stride must be positive")
    }
    let xs = self.materialize_raw()
    let out : Array[Array[T]] = []
    let mut pos = 0
    while pos + size <= xs.length() {
      let win : Array[T] = Array(capacity=size)
      for j = pos; j < pos + size; j = j + 1 {
        win.push(xs[j])
      }
      out.push(win)
      pos = pos + stride
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
/// Deterministic sliding-buffer shuffle using `@moonrand/key`.
pub fn[T] DataPipe::shuffle_buffer(
  self : DataPipe[T],
  window~ : Int32,
  seed~ : UInt64 = 0UL,
) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    if window <= 1 {
      return self.materialize_raw()
    }
    let xs = self.materialize_raw()
    let out : Array[T] = Array(capacity=xs.length())
    let buf : Array[T] = []
    let rkey = @key.Key::new(seed)
    let mut step = 0UL
    for x in xs {
      if buf.length() < window {
        buf.push(x)
      } else {
        let pick = (rkey.hash_at(step) % buf.length().to_uint64()).to_int()
        out.push(buf[pick])
        buf[pick] = x
        step = step + 1UL
      }
    }
    while !buf.is_empty() {
      let pick = (rkey.hash_at(step) % buf.length().to_uint64()).to_int()
      out.push(buf.remove(pick))
      step = step + 1UL
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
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
pub fn[T] DataPipe::collect(self : DataPipe[T]) -> Array[T] raise @col.Refused {
  self.materialize_raw()
}

///|
/// Consume items one by one while clearing each transient slot via `defer`.
pub fn[T] DataPipe::for_each_releasing(
  self : DataPipe[T],
  f : (T) -> Unit raise @col.Refused,
) -> Unit raise @col.Refused {
  let xs = self.materialize_raw()
  defer xs.clear()
  for i = 0; i < xs.length(); i = i + 1 {
    let slot : Array[T] = [xs[i]]
    defer slot.clear()
    f(slot[0])
  }
}
