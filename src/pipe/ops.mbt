///|
/// Map each item through `f`.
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
/// Keep only items satisfying `pred`.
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
/// Expand each item into zero or more output items.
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
/// Keep at most the first `count` items.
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
/// Skip the first `count` items.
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
/// Transform items in fixed-size batches of `batch_size`.
pub fn[T, U] DataPipe::map_batch(
  self : DataPipe[T],
  batch_size : Int32,
  f : (Array[T]) -> Array[U] raise @col.Refused,
) -> DataPipe[U] {
  let pull = fn() -> Array[U] raise @col.Refused {
    if batch_size <= 0 {
      raise @col.Malformed(
        "map_batch batch_size must be positive, got \{batch_size}",
      )
    }
    let xs = self.materialize_raw()
    let out : Array[U] = []
    let mut off = 0
    while off < xs.length() {
      let end = if off + batch_size < xs.length() {
        off + batch_size
      } else {
        xs.length()
      }
      let batch : Array[T] = Array(capacity=end - off)
      for i = off; i < end; i = i + 1 {
        batch.push(xs[i])
      }
      for y in f(batch) {
        out.push(y)
      }
      off = end
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: self.is_ephemeral, }
}

///|
/// Apply a `&FrameTransform` to each `DataFrame` flowing through this pipe.
pub fn DataPipe::apply_transform(
  self : DataPipe[@col.DataFrame],
  transform : &FrameTransform,
) -> DataPipe[@col.DataFrame] {
  self.map(df => transform.transform_frame(df))
}

///|
/// Pair elements positionally from `self` and `other`, stopping at the shorter pipe.
pub fn[A, B] DataPipe::zip(
  self : DataPipe[A],
  other : DataPipe[B],
) -> DataPipe[(A, B)] {
  let pull = fn() -> Array[(A, B)] raise @col.Refused {
    let xs = self.materialize_raw()
    let ys = other.materialize_raw()
    let n = if xs.length() < ys.length() { xs.length() } else { ys.length() }
    let out : Array[(A, B)] = Array(capacity=n)
    for i = 0; i < n; i = i + 1 {
      out.push((xs[i], ys[i]))
    }
    out
  }
  {
    pull,
    cached: None,
    cache_limit: -1,
    is_ephemeral: self.is_ephemeral || other.is_ephemeral,
  }
}

///|
/// Concatenate all elements of `self` followed by all elements of `other`.
pub fn[T] DataPipe::concat(
  self : DataPipe[T],
  other : DataPipe[T],
) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    let xs = self.materialize_raw()
    let ys = other.materialize_raw()
    let out : Array[T] = Array(capacity=xs.length() + ys.length())
    for x in xs {
      out.push(x)
    }
    for y in ys {
      out.push(y)
    }
    out
  }
  {
    pull,
    cached: None,
    cache_limit: -1,
    is_ephemeral: self.is_ephemeral || other.is_ephemeral,
  }
}

///|
/// Alternate elements from `self` and `other`, appending any remaining tail.
pub fn[T] DataPipe::interleave(
  self : DataPipe[T],
  other : DataPipe[T],
) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    let xs = self.materialize_raw()
    let ys = other.materialize_raw()
    let nx = xs.length()
    let ny = ys.length()
    let out : Array[T] = Array(capacity=nx + ny)
    let limit = if nx > ny { nx } else { ny }
    for i = 0; i < limit; i = i + 1 {
      if i < nx {
        out.push(xs[i])
      }
      if i < ny {
        out.push(ys[i])
      }
    }
    out
  }
  {
    pull,
    cached: None,
    cache_limit: -1,
    is_ephemeral: self.is_ephemeral || other.is_ephemeral,
  }
}

///|
/// Deterministically multiplex multiple pipes according to non-negative sampling `weights`.
pub fn[T] sample_mux(
  pipes : Array[DataPipe[T]],
  weights : Array[Double],
  seed~ : UInt64 = 0UL,
) -> DataPipe[T] {
  let pull = fn() -> Array[T] raise @col.Refused {
    if pipes.is_empty() || pipes.length() != weights.length() {
      raise @col.ShapeMismatch(
        "pipes and weights must be non-empty and equal length",
      )
    }
    let streams = pipes.map(p => p.materialize_raw())
    let cursors : Array[Int32] = Array::make(streams.length(), 0)
    let out : Array[T] = []
    let rk = @key.Key::new(seed)
    let mut step = 0UL
    while true {
      let mut total_w = 0.0
      for i = 0; i < streams.length(); i = i + 1 {
        if cursors[i] < streams[i].length() && weights[i] > 0.0 {
          total_w = total_w + weights[i]
        }
      }
      if total_w <= 0.0 {
        break
      }
      let target = rk.uniform_f64(step) * total_w
      step = step + 1UL
      let mut acc = 0.0
      let mut chosen = -1
      for i = 0; i < streams.length(); i = i + 1 {
        if cursors[i] < streams[i].length() && weights[i] > 0.0 {
          acc = acc + weights[i]
          if acc >= target || chosen == -1 {
            chosen = i
            if acc >= target {
              break
            }
          }
        }
      }
      let c = cursors[chosen]
      out.push(streams[chosen][c])
      cursors[chosen] = c + 1
    }
    out
  }
  { pull, cached: None, cache_limit: -1, is_ephemeral: false, }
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
