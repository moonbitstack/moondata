///|
/// Configuration record for `DataLoader` using `@moonknob` three-tier precedence.
#derive(Eq, Debug)
pub(all) struct LoaderConfig {
  batch_size : Int32
  drop_last : Bool
  prefetch : Int32
  workers : Int32
  load_policy : @dataset.LoadPolicy
  release_after_batch : Bool
  seed : UInt64
}

///|
/// Sensible default `DataLoader` preset (`batch_size=32`, lazy bounded cache).
pub let default_loader_config : LoaderConfig = {
  batch_size: 32,
  drop_last: false,
  prefetch: 2,
  workers: 1,
  load_policy: Lazy(cache_limit=256),
  release_after_batch: false,
  seed: 0UL,
}

///|
/// Resolve `LoaderConfig` merging `default_loader_config < config < flat overrides`.
pub fn LoaderConfig::resolve(
  config~ : LoaderConfig = default_loader_config,
  batch_size? : Int32,
  drop_last? : Bool,
  prefetch? : Int32,
  workers? : Int32,
  load_policy? : @dataset.LoadPolicy,
  release_after_batch? : Bool,
  seed? : UInt64,
  wins~ : @moonknob.Wins = Extra,
) -> LoaderConfig {
  let m = @moonknob.Merge::new(wins)
  {
    batch_size: m.pick("batch_size", config.batch_size, batch_size),
    drop_last: m.pick("drop_last", config.drop_last, drop_last),
    prefetch: m.pick("prefetch", config.prefetch, prefetch),
    workers: m.pick("workers", config.workers, workers),
    load_policy: m.pick("load_policy", config.load_policy, load_policy),
    release_after_batch: m.pick(
      "release_after_batch",
      config.release_after_batch,
      release_after_batch,
    ),
    seed: m.pick("seed", config.seed, seed),
  }
}

///|
/// Exact mid-epoch checkpoint cursor enabling bit-identical `DataLoader` resume.
#derive(Eq, Debug, ToJson, FromJson)
pub(all) struct LoaderState {
  epoch : Int32
  batch_index : Int32
  cursor : Int32
  seed : UInt64
}

///|
/// Deterministic, checkpointable batch loader supporting `Eager`, `Lazy`, `OnDemand`,
/// double-buffered worker `prefetch` (`@moondask/tbb`), and `defer`-scoped immediate batch release.
pub struct DataLoader[T, B] {
  ds : @dataset.Dataset[T]
  sampler : &@sample.Sampler
  collate : Collate[T, B]
  config : LoaderConfig
  mut epoch : Int32
  mut batch_index : Int32
  mut cursor : Int32
  mut fetched_cursor : Int32
  prefetch_buf : Array[(Int32, B)]
  mut prefetch_head : Int32
  mut order : Array[Int32]
}

///|
pub fn[T, B] DataLoader::new(
  ds : @dataset.Dataset[T],
  sampler : &@sample.Sampler,
  collate : Collate[T, B],
  config~ : LoaderConfig = default_loader_config,
  epoch~ : Int32 = 0,
) -> DataLoader[T, B] raise @col.Refused {
  if config.batch_size <= 0 {
    raise @col.Malformed(
      "DataLoader batch_size must be positive, got \{config.batch_size}",
    )
  }
  let order = sampler.sample_indices(epoch)
  {
    ds,
    sampler,
    collate,
    config,
    epoch,
    batch_index: 0,
    cursor: 0,
    fetched_cursor: 0,
    prefetch_buf: [],
    prefetch_head: 0,
    order,
  }
}

///|
pub fn[T, B] DataLoader::config(self : DataLoader[T, B]) -> LoaderConfig {
  self.config
}

///|
pub fn[T, B] DataLoader::state(self : DataLoader[T, B]) -> LoaderState {
  {
    epoch: self.epoch,
    batch_index: self.batch_index,
    cursor: self.cursor,
    seed: self.config.seed,
  }
}

///|
fn[T, B] DataLoader::clear_prefetch(self : DataLoader[T, B]) -> Unit {
  self.prefetch_buf.clear()
  self.prefetch_head = 0
  self.fetched_cursor = self.cursor
}

///|
/// Reset loader to the beginning of `epoch` and draw a fresh deterministic index order.
pub fn[T, B] DataLoader::reset_epoch(
  self : DataLoader[T, B],
  epoch : Int32,
) -> Unit raise @col.Refused {
  self.epoch = epoch
  self.batch_index = 0
  self.cursor = 0
  self.clear_prefetch()
  self.order = self.sampler.sample_indices(epoch)
}

///|
/// Restore loader to an exact saved mid-epoch `LoaderState`.
/// Any unconsumed prefetched batches are discarded so resumed output matches uninterrupted runs.
pub fn[T, B] DataLoader::resume_from(
  self : DataLoader[T, B],
  state : LoaderState,
) -> Unit raise @col.Refused {
  self.epoch = state.epoch
  self.order = self.sampler.sample_indices(state.epoch)
  if state.cursor < 0 || state.cursor > self.order.length() {
    raise @col.Malformed(
      "LoaderState cursor \{state.cursor} out of bounds [0, \{self.order.length()}]",
    )
  }
  self.batch_index = state.batch_index
  self.cursor = state.cursor
  self.clear_prefetch()
}

///|
fn[T, B] DataLoader::load_one_batch(
  self : DataLoader[T, B],
  start : Int32,
) -> (Int32, B)? raise @col.Refused {
  let total = self.order.length()
  let rem = total - start
  if rem <= 0 {
    return None
  }
  if self.config.drop_last && rem < self.config.batch_size {
    return None
  }
  let take_n = if rem < self.config.batch_size {
    rem
  } else {
    self.config.batch_size
  }
  let items : Array[T] = Array(capacity=take_n)
  defer items.clear()
  if self.config.workers > 1 && take_n > 1 {
    let slots : Array[T?] = Array::make(take_n, None)
    let errs : Array[@col.Refused?] = Array::make(take_n, None)
    let grain = {
      let w = self.config.workers
      let g = (take_n + w - 1) / w
      if g < 1 {
        1
      } else {
        g
      }
    }
    @tbb.parallel_for(0, take_n, grain~, fn(lo, hi) {
      for i = lo; i < hi; i = i + 1 {
        try {
          slots[i] = Some(self.ds.get(self.order[start + i]))
        } catch {
          err => errs[i] = Some(err)
        }
      }
    })
    for i = 0; i < take_n; i = i + 1 {
      match errs[i] {
        Some(err) => raise err
        None => ()
      }
      match slots[i] {
        Some(v) => items.push(v)
        None => raise @col.Broken("worker prefetch slot missing at index \{i}")
      }
    }
  } else {
    for i = 0; i < take_n; i = i + 1 {
      items.push(self.ds.get(self.order[start + i]))
    }
  }
  Some((take_n, self.collate.collate(items)))
}

///|
fn[T, B] DataLoader::fill_prefetch(
  self : DataLoader[T, B],
) -> Unit raise @col.Refused {
  if self.config.prefetch <= 0 {
    return
  }
  if self.prefetch_head > 0 && self.prefetch_head >= self.prefetch_buf.length() {
    self.prefetch_buf.clear()
    self.prefetch_head = 0
  }
  while self.prefetch_buf.length() - self.prefetch_head < self.config.prefetch {
    match self.load_one_batch(self.fetched_cursor) {
      Some((take_n, batch)) => {
        self.prefetch_buf.push((take_n, batch))
        self.fetched_cursor = self.fetched_cursor + take_n
      }
      None => break
    }
  }
}

///|
/// Pull the next collated batch, or `None` when the epoch is exhausted.
pub fn[T, B] DataLoader::next_batch(
  self : DataLoader[T, B],
) -> B? raise @col.Refused {
  if self.config.prefetch > 0 {
    self.fill_prefetch()
    if self.prefetch_head < self.prefetch_buf.length() {
      let (take_n, batch) = self.prefetch_buf[self.prefetch_head]
      self.prefetch_head = self.prefetch_head + 1
      self.cursor = self.cursor + take_n
      self.batch_index = self.batch_index + 1
      if self.prefetch_head >= self.prefetch_buf.length() {
        self.prefetch_buf.clear()
        self.prefetch_head = 0
      }
      return Some(batch)
    }
    return None
  }
  match self.load_one_batch(self.cursor) {
    Some((take_n, batch)) => {
      self.cursor = self.cursor + take_n
      self.fetched_cursor = self.cursor
      self.batch_index = self.batch_index + 1
      Some(batch)
    }
    None => None
  }
}

///|
/// Scoped batch iteration releasing the transient raw items and batch holder via `defer` after `f` returns or raises.
pub fn[T, B, R] DataLoader::with_next_batch(
  self : DataLoader[T, B],
  f : (B) -> R raise @col.Refused,
) -> R? raise @col.Refused {
  match self.next_batch() {
    Some(batch) => {
      let slot : Array[B] = [batch]
      defer slot.clear()
      Some(f(slot[0]))
    }
    None => None
  }
}

///|
/// Drain all remaining batches in the current epoch.
pub fn[T, B] DataLoader::collect_epoch(
  self : DataLoader[T, B],
) -> Array[B] raise @col.Refused {
  let out : Array[B] = []
  while true {
    match self.next_batch() {
      Some(b) => out.push(b)
      None => break
    }
  }
  out
}
