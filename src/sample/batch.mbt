///|
/// Batch sampler that interleaves classes so every batch mirrors dataset class ratios.
pub struct StratifiedBatchSampler {
  labels : Array[Int32]
  batch_size : Int32
  seed : UInt64
}

///|
/// Construct a stratified batch sampler preserving class balance across batches.
pub fn StratifiedBatchSampler::new(
  labels : ArrayView[Int32],
  batch_size~ : Int32,
  seed~ : UInt64 = 0UL,
) -> StratifiedBatchSampler raise @col.Refused {
  if batch_size <= 0 {
    raise @col.Malformed("batch_size must be positive")
  }
  { labels: labels.to_owned(), batch_size, seed, }
}

///|
pub impl BatchSampler for StratifiedBatchSampler with fn sample_batches(
  self,
  epoch,
) {
  let by_c : Map[Int32, Array[Int32]] = Map([])
  let classes : Array[Int32] = []
  for i = 0; i < self.labels.length(); i = i + 1 {
    let c = self.labels[i]
    match by_c.get(c) {
      Some(a) => a.push(i)
      None => {
        by_c[c] = [i]
        classes.push(c)
      }
    }
  }
  classes.sort()
  let rkey = @key.Key::new(self.seed).fold_in(epoch.to_uint64())
  let interleaved : Array[Int32] = []
  let mut max_len = 0
  for c in classes {
    let arr = by_c[c]
    shuffle_ids(arr, rkey.fold_in(c.to_uint64()))
    if arr.length() > max_len {
      max_len = arr.length()
    }
  }
  for pos = 0; pos < max_len; pos = pos + 1 {
    for c in classes {
      let arr = by_c[c]
      if pos < arr.length() {
        interleaved.push(arr[pos])
      }
    }
  }
  let batches : Array[Array[Int32]] = []
  let mut start = 0
  while start < interleaved.length() {
    let end = if start + self.batch_size < interleaved.length() {
      start + self.batch_size
    } else {
      interleaved.length()
    }
    let b : Array[Int32] = Array(capacity=end - start)
    for i = start; i < end; i = i + 1 {
      b.push(interleaved[i])
    }
    batches.push(b)
    start = end
  }
  batches
}

///|
/// Groups indices of similar sequence length or graph size into megabuckets to cut padding waste.
pub struct BucketByLengthSampler {
  lengths : Array[Int32]
  batch_size : Int32
  bucket_mult : Int32
  seed : UInt64
}

///|
/// Construct a length-bucketing batch sampler.
pub fn BucketByLengthSampler::new(
  lengths : ArrayView[Int32],
  batch_size~ : Int32,
  bucket_mult~ : Int32 = 8,
  seed~ : UInt64 = 0UL,
) -> BucketByLengthSampler raise @col.Refused {
  if batch_size <= 0 || bucket_mult <= 0 {
    raise @col.Malformed("batch_size and bucket_mult must be positive")
  }
  { lengths: lengths.to_owned(), batch_size, bucket_mult, seed, }
}

///|
pub impl BatchSampler for BucketByLengthSampler with fn sample_batches(
  self,
  epoch,
) {
  let n = self.lengths.length()
  let ids : Array[Int32] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    ids.push(i)
  }
  let rkey = @key.Key::new(self.seed).fold_in(epoch.to_uint64())
  shuffle_ids(ids, rkey)
  let mega = self.batch_size * self.bucket_mult
  let batches : Array[Array[Int32]] = []
  let mut pos = 0
  while pos < n {
    let mend = if pos + mega < n { pos + mega } else { n }
    let chunk : Array[Int32] = Array(capacity=mend - pos)
    for i = pos; i < mend; i = i + 1 {
      chunk.push(ids[i])
    }
    chunk.sort_by(fn(a, b) { self.lengths[a] - self.lengths[b] })
    let mut bpos = 0
    while bpos < chunk.length() {
      let bend = if bpos + self.batch_size < chunk.length() {
        bpos + self.batch_size
      } else {
        chunk.length()
      }
      let b : Array[Int32] = Array(capacity=bend - bpos)
      for j = bpos; j < bend; j = j + 1 {
        b.push(chunk[j])
      }
      batches.push(b)
      bpos = bend
    }
    pos = mend
  }
  let order : Array[Int32] = Array(capacity=batches.length())
  for i = 0; i < batches.length(); i = i + 1 {
    order.push(i)
  }
  shuffle_ids(order, rkey.fold_in(0x9e3779b9UL))
  let out : Array[Array[Int32]] = Array(capacity=batches.length())
  for oi in order {
    out.push(batches[oi])
  }
  out
}

///|
/// A single few-shot meta-learning episode containing disjoint support and query index sets.
#derive(Eq, Debug)
pub(all) struct EpisodicTask {
  support : Array[Int32]
  query : Array[Int32]
  classes : Array[Int32]
}

///|
/// N-way K-shot + Q-query episodic task sampler shared across `moondl/auto` and `moongl/auto`.
pub struct EpisodicSampler {
  by_class : Map[Int32, Array[Int32]]
  classes : Array[Int32]
  n_way : Int32
  k_shot : Int32
  q_query : Int32
  episodes : Int32
  seed : UInt64
}

///|
/// Construct an N-way K-shot episodic sampler.
pub fn EpisodicSampler::new(
  labels : ArrayView[Int32],
  n_way~ : Int32,
  k_shot~ : Int32,
  q_query~ : Int32,
  episodes~ : Int32,
  seed~ : UInt64 = 0UL,
) -> EpisodicSampler raise @col.Refused {
  if n_way < 1 || k_shot < 1 || q_query < 1 || episodes < 1 {
    raise @col.Malformed(
      "EpisodicSampler requires n_way, k_shot, q_query, episodes >= 1",
    )
  }
  let by_class : Map[Int32, Array[Int32]] = Map([])
  let classes : Array[Int32] = []
  for i = 0; i < labels.length(); i = i + 1 {
    let c = labels[i]
    match by_class.get(c) {
      Some(a) => a.push(i)
      None => {
        by_class[c] = [i]
        classes.push(c)
      }
    }
  }
  classes.sort()
  if classes.length() < n_way {
    raise @col.Malformed(
      "EpisodicSampler needs at least \{n_way} classes, got \{classes.length()}",
    )
  }
  let need = k_shot + q_query
  for c in classes {
    if by_class[c].length() < need {
      raise @col.Malformed(
        "class \{c} has \{by_class[c].length()} items, need k_shot+q_query=\{need}",
      )
    }
  }
  { by_class, classes, n_way, k_shot, q_query, episodes, seed, }
}

///|
/// Sample `episodes` deterministic few-shot tasks for `epoch`.
pub fn EpisodicSampler::sample_episodes(
  self : EpisodicSampler,
  epoch : Int32,
) -> Array[EpisodicTask] {
  let root = @key.Key::new(self.seed).fold_in(epoch.to_uint64())
  let tasks : Array[EpisodicTask] = Array(capacity=self.episodes)
  for e = 0; e < self.episodes; e = e + 1 {
    let ekey = root.fold_in(e.to_uint64())
    let pool = self.classes.copy()
    shuffle_ids(pool, ekey)
    let chosen : Array[Int32] = Array(capacity=self.n_way)
    let support : Array[Int32] = Array(capacity=self.n_way * self.k_shot)
    let query : Array[Int32] = Array(capacity=self.n_way * self.q_query)
    for w = 0; w < self.n_way; w = w + 1 {
      let c = pool[w]
      chosen.push(c)
      let items = self.by_class[c].copy()
      shuffle_ids(items, ekey.fold_in(c.to_uint64()))
      for s = 0; s < self.k_shot; s = s + 1 {
        support.push(items[s])
      }
      for q = 0; q < self.q_query; q = q + 1 {
        query.push(items[self.k_shot + q])
      }
    }
    tasks.push({ support, query, classes: chosen, })
  }
  tasks
}
