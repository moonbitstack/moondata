///|
/// Byte offset and length of a single record inside a 64-bit `ByteSource` (>2 GiB capable).
#derive(Eq, Debug)
pub(all) struct ShardEntry {
  offset : Int64
  length : Int32
}

///|
pub fn ShardEntry::new(offset : Int64, length : Int32) -> ShardEntry {
  { offset, length, }
}

///|
/// Sharded random-access dataset backed by a 64-bit `@slice.ByteSource` and `LoadPolicy`.
pub struct ShardedDataset[T] {
  source : &@slice.ByteSource
  entries : Array[ShardEntry]
  decoder : (Bytes) -> T raise @col.Refused
  storage : StorageDataset[T]
}

///|
pub fn[T] ShardedDataset::new(
  source : &@slice.ByteSource,
  entries : Array[ShardEntry],
  decoder : (Bytes) -> T raise @col.Refused,
  policy~ : LoadPolicy = Lazy(cache_limit=64),
  fingerprint? : String,
) -> ShardedDataset[T] raise @col.Refused {
  let total = source.length()
  let copied = entries.copy()
  let h = Hasher::new()
  h.write_string("sharded")
  h.write_i64(total)
  h.write_i32(copied.length())
  for e in copied {
    if e.offset < 0L || e.length < 0 || e.offset + e.length.to_int64() > total {
      raise @col.Malformed(
        "shard entry (offset=\{e.offset}, length=\{e.length}) exceeds source length \{total}",
      )
    }
    h.write_i64(e.offset)
    h.write_i32(e.length)
  }
  let fp = match fingerprint {
    Some(s) => s
    None => h.finish()
  }
  let load_fn = fn(i : Int32) -> T raise @col.Refused {
    let entry = copied[i]
    let raw = @slice.read_bytes_at(source, entry.offset, entry.length) catch {
      err => raise @col.Broken("shard read failed at index \{i}: \{err}")
    }
    decoder(raw)
  }
  let storage = StorageDataset::new(
    copied.length(),
    load_fn,
    policy~,
    fingerprint=fp,
  )
  { source, entries: copied, decoder, storage, }
}

///|
pub fn[T] ShardedDataset::length(self : ShardedDataset[T]) -> Int32 {
  self.entries.length()
}

///|
pub fn[T] ShardedDataset::source_length(self : ShardedDataset[T]) -> Int64 {
  self.source.length()
}

///|
pub fn[T] ShardedDataset::load_count(self : ShardedDataset[T]) -> Int32 {
  self.storage.load_count()
}

///|
pub fn[T] ShardedDataset::cached_count(self : ShardedDataset[T]) -> Int32 {
  self.storage.cached_count()
}

///|
pub fn[T] ShardedDataset::policy(self : ShardedDataset[T]) -> LoadPolicy {
  self.storage.policy()
}

///|
#alias("_[_]")
pub fn[T] ShardedDataset::at(
  self : ShardedDataset[T],
  index : Int32,
) -> T raise @col.Refused {
  self.storage.at(index)
}

///|
/// Load one shard record for the scope of `f`, clearing the transient holder via `defer`.
pub fn[T, R] ShardedDataset::with_item(
  self : ShardedDataset[T],
  index : Int32,
  f : (T) -> R raise @col.Refused,
) -> R raise @col.Refused {
  self.storage.with_item(index, f)
}

///|
/// Load a batch of shard records for the scope of `f`, clearing the transient buffer via `defer`.
pub fn[T, R] ShardedDataset::with_batch(
  self : ShardedDataset[T],
  indices : ArrayView[Int32],
  f : (Array[T]) -> R raise @col.Refused,
) -> R raise @col.Refused {
  self.storage.with_batch(indices, f)
}

///|
/// Immediately evict all cached shard items to reclaim memory.
pub fn[T] ShardedDataset::evict_cache(self : ShardedDataset[T]) -> Unit {
  self.storage.evict_cache()
}

///|
/// Switch this sharded dataset to a new `LoadPolicy` without copying the underlying source.
pub fn[T] ShardedDataset::with_policy(
  self : ShardedDataset[T],
  policy : LoadPolicy,
) -> ShardedDataset[T] raise @col.Refused {
  ShardedDataset::new(
    self.source,
    self.entries,
    self.decoder,
    policy~,
    fingerprint=self.storage.fingerprint(),
  )
}

///|
pub fn[T] ShardedDataset::fingerprint(self : ShardedDataset[T]) -> String {
  self.storage.fingerprint()
}

///|
pub fn[T] ShardedDataset::as_dataset(self : ShardedDataset[T]) -> Dataset[T] {
  { len: self.length(), getter: i => self.at(i), fp: self.fingerprint(), }
}
