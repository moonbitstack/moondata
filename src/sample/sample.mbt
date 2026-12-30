///|
/// Open index sampler contract returning deterministic indices for a given epoch.
pub(open) trait Sampler {
  fn sample_indices(Self, Int32) -> Array[Int32] raise @col.Refused
}

///|
/// Open batch sampler contract returning pre-grouped batches of indices.
pub(open) trait BatchSampler {
  fn sample_batches(Self, Int32) -> Array[Array[Int32]] raise @col.Refused
}

///|
fn shuffle_ids(items : Array[Int32], k : @key.Key) -> Unit {
  let n = items.length()
  for i = n - 1; i > 0; i = i - 1 {
    let j = (k.hash_at(i.to_uint64()) % (i + 1).to_uint64()).to_int()
    let tmp = items[i]
    items[i] = items[j]
    items[j] = tmp
  }
}

///|
/// Yields indices `0, 1, ..., n - 1` in order.
pub struct SequentialSampler {
  n : Int32
}

///|
/// Construct a sequential sampler over `0..<n`.
pub fn SequentialSampler::new(
  n : Int32,
) -> SequentialSampler raise @col.Refused {
  if n < 0 {
    raise @col.Malformed("SequentialSampler requires n >= 0, got \{n}")
  }
  { n, }
}

///|
pub impl Sampler for SequentialSampler with fn sample_indices(self, _epoch) {
  let out : Array[Int32] = Array(capacity=self.n)
  for i = 0; i < self.n; i = i + 1 {
    out.push(i)
  }
  out
}

///|
/// Deterministic permutation sampler keyed by `(seed, epoch)`.
pub struct RandomSampler {
  n : Int32
  seed : UInt64
}

///|
/// Construct a random permutation sampler over `0..<n`.
pub fn RandomSampler::new(
  n : Int32,
  seed~ : UInt64 = 0UL,
) -> RandomSampler raise @col.Refused {
  if n < 0 {
    raise @col.Malformed("RandomSampler requires n >= 0, got \{n}")
  }
  { n, seed, }
}

///|
pub impl Sampler for RandomSampler with fn sample_indices(self, epoch) {
  let out : Array[Int32] = Array(capacity=self.n)
  for i = 0; i < self.n; i = i + 1 {
    out.push(i)
  }
  shuffle_ids(out, @key.Key::new(self.seed).fold_in(epoch.to_uint64()))
  out
}

///|
/// Weighted sampling with replacement plus unbiased importance-weight corrections.
pub struct WeightedRandomSampler {
  probs : Array[Double]
  cdf : Array[Double]
  num_samples : Int32
  seed : UInt64
}

///|
/// Construct a weighted random sampler with replacement.
pub fn WeightedRandomSampler::new(
  weights : ArrayView[Double],
  num_samples~ : Int32,
  seed~ : UInt64 = 0UL,
) -> WeightedRandomSampler raise @col.Refused {
  if weights.is_empty() || num_samples < 0 {
    raise @col.Malformed("WeightedRandomSampler requires non-empty weights")
  }
  let mut sum = 0.0
  for w in weights {
    if w < 0.0 || w.is_nan() || w.is_inf() {
      raise @col.Malformed("weights must be finite and non-negative")
    }
    sum = sum + w
  }
  if sum <= 0.0 {
    raise @col.Malformed("sum of weights must be positive")
  }
  let probs : Array[Double] = Array(capacity=weights.length())
  let cdf : Array[Double] = Array(capacity=weights.length())
  let mut acc = 0.0
  for w in weights {
    let p = w / sum
    probs.push(p)
    acc = acc + p
    cdf.push(acc)
  }
  cdf[cdf.length() - 1] = 1.0
  { probs, cdf, num_samples, seed, }
}

///|
/// Normalized inverse-probability importance weights `1 / (N * p_i)` for sampled indices.
pub fn WeightedRandomSampler::importance_weights(
  self : WeightedRandomSampler,
  indices : ArrayView[Int32],
) -> Array[Double] {
  let n = self.probs.length().to_double()
  let out : Array[Double] = Array(capacity=indices.length())
  let mut max_w = 0.0
  for idx in indices {
    let p = self.probs[idx]
    let w = if p > 0.0 { 1.0 / (n * p) } else { 0.0 }
    out.push(w)
    if w > max_w {
      max_w = w
    }
  }
  if max_w > 0.0 {
    for i = 0; i < out.length(); i = i + 1 {
      out[i] = out[i] / max_w
    }
  }
  out
}

///|
pub impl Sampler for WeightedRandomSampler with fn sample_indices(self, epoch) {
  let k = @key.Key::new(self.seed).fold_in(epoch.to_uint64())
  let out : Array[Int32] = Array(capacity=self.num_samples)
  let m = self.cdf.length()
  for s = 0; s < self.num_samples; s = s + 1 {
    let u = k.uniform_f64(s.to_uint64())
    let mut lo = 0
    let mut hi = m - 1
    while lo < hi {
      let mid = lo + (hi - lo) / 2
      if self.cdf[mid] < u {
        lo = mid + 1
      } else {
        hi = mid
      }
    }
    out.push(lo)
  }
  out
}

///|
/// Disjoint shard sampler assigning each rank an equal slice across `num_replicas` workers.
pub struct DistributedSampler {
  n : Int32
  num_replicas : Int32
  rank : Int32
  shuffle : Bool
  seed : UInt64
}

///|
/// Construct a distributed shard sampler for worker `rank` of `num_replicas`.
pub fn DistributedSampler::new(
  n : Int32,
  num_replicas~ : Int32,
  rank~ : Int32,
  shuffle~ : Bool = true,
  seed~ : UInt64 = 0UL,
) -> DistributedSampler raise @col.Refused {
  if n < 0 || num_replicas < 1 || rank < 0 || rank >= num_replicas {
    raise @col.Malformed(
      "DistributedSampler requires n >= 0, num_replicas >= 1, 0 <= rank < num_replicas",
    )
  }
  { n, num_replicas, rank, shuffle, seed, }
}

///|
pub impl Sampler for DistributedSampler with fn sample_indices(self, epoch) {
  let ids : Array[Int32] = Array(capacity=self.n)
  for i = 0; i < self.n; i = i + 1 {
    ids.push(i)
  }
  if self.shuffle {
    shuffle_ids(ids, @key.Key::new(self.seed).fold_in(epoch.to_uint64()))
  }
  let out : Array[Int32] = []
  let mut i = self.rank
  while i < self.n {
    out.push(ids[i])
    i = i + self.num_replicas
  }
  out
}
