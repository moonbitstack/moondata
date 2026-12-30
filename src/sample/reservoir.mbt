///|
fn unit_open(k : @key.Key, step : UInt64) -> Double {
  let u = k.uniform_f64(step)
  if u <= 1.0e-15 {
    1.0e-15
  } else if u >= 1.0 - 1.0e-15 {
    1.0 - 1.0e-15
  } else {
    u
  }
}

///|
/// Vitter `Algorithm L` uniform reservoir sampling in `O(k log(N / k))` time
/// and constant `O(k)` memory over an arbitrary-length stream.
pub fn[T] reservoir_sample(
  items : ArrayView[T],
  k : Int32,
  seed~ : UInt64 = 0UL,
) -> Array[T] raise @col.Refused {
  if k < 0 {
    raise @col.Malformed("reservoir_sample requires k >= 0, got \{k}")
  }
  let n = items.length()
  if k == 0 || n == 0 {
    return []
  }
  if n <= k {
    return items.to_owned()
  }
  let res : Array[T] = Array(capacity=k)
  for i = 0; i < k; i = i + 1 {
    res.push(items[i])
  }
  let rk = @key.Key::new(seed)
  let mut step = 0UL
  let mut w = @math.exp(@math.ln(unit_open(rk, step)) / k.to_double())
  step = step + 1UL
  let mut idx = k - 1
  while true {
    let u = unit_open(rk, step)
    step = step + 1UL
    let skip = (@math.ln(u) / @math.ln(1.0 - w)).floor().to_int() + 1
    idx = idx + skip
    if idx >= n {
      break
    }
    let pick = (rk.hash_at(step) % k.to_uint64()).to_int()
    step = step + 1UL
    res[pick] = items[idx]
    w = w * @math.exp(@math.ln(unit_open(rk, step)) / k.to_double())
    step = step + 1UL
  }
  res
}

///|
/// Efraimidis-Spirakis weighted reservoir sampling without replacement (`A-Res` / `A-ExpJ` keys)
/// assigning each item key `u^(1/w_i)` and keeping the top `k` keys.
pub fn[T] weighted_reservoir_sample(
  items : ArrayView[T],
  weights : ArrayView[Double],
  k : Int32,
  seed~ : UInt64 = 0UL,
) -> Array[T] raise @col.Refused {
  let n = items.length()
  if n != weights.length() {
    raise @col.ShapeMismatch("items and weights must have identical lengths")
  }
  if k < 0 {
    raise @col.Malformed("weighted_reservoir_sample requires k >= 0, got \{k}")
  }
  if k == 0 || n == 0 {
    return []
  }
  let rk = @key.Key::new(seed)
  let keys : Array[(Double, Int32)] = []
  for i = 0; i < n; i = i + 1 {
    let w = weights[i]
    if w < 0.0 || w.is_nan() || w.is_inf() {
      raise @col.Malformed("weights must be finite and non-negative")
    }
    if w == 0.0 {
      continue
    }
    let score = @math.ln(unit_open(rk, i.to_uint64())) / w
    keys.push((score, i))
  }
  keys.sort_by(fn(a, b) {
    if a.0 > b.0 {
      -1
    } else if a.0 < b.0 {
      1
    } else {
      a.1 - b.1
    }
  })
  let take = if k < keys.length() { k } else { keys.length() }
  let out : Array[T] = Array(capacity=take)
  for i = 0; i < take; i = i + 1 {
    out.push(items[keys[i].1])
  }
  out
}

///|
/// Per-stratum streaming uniform reservoir maintaining up to `cap` items per stratum label.
pub struct StratifiedReservoir[T] {
  cap : Int32
  seed : UInt64
  buckets : Map[String, Array[T]]
  seen : Map[String, Int32]
  mut step : UInt64
}

///|
/// Construct a new empty `StratifiedReservoir` with per-stratum capacity `cap`.
pub fn[T] StratifiedReservoir::new(
  cap : Int32,
  seed~ : UInt64 = 0UL,
) -> StratifiedReservoir[T] raise @col.Refused {
  if cap < 1 {
    raise @col.Malformed("StratifiedReservoir requires cap >= 1, got \{cap}")
  }
  { cap, seed, buckets: Map([]), seen: Map([]), step: 0UL, }
}

///|
/// Feed one `(stratum, item)` observation into the reservoir in `O(1)` time.
pub fn[T] StratifiedReservoir::push(
  self : StratifiedReservoir[T],
  stratum : String,
  item : T,
) -> Unit {
  let count = self.seen.get(stratum).unwrap_or(0) + 1
  self.seen[stratum] = count
  match self.buckets.get(stratum) {
    None => self.buckets[stratum] = [item]
    Some(arr) =>
      if arr.length() < self.cap {
        arr.push(item)
      } else {
        let rk = @key.Key::new(self.seed)
        let j = (rk.hash_at(self.step) % count.to_uint64()).to_int()
        self.step = self.step + 1UL
        if j < self.cap {
          arr[j] = item
        }
      }
  }
}

///|
/// Snapshot retained items for a given `stratum`.
pub fn[T] StratifiedReservoir::get(
  self : StratifiedReservoir[T],
  stratum : String,
) -> Array[T] {
  match self.buckets.get(stratum) {
    Some(arr) => arr.copy()
    None => []
  }
}
