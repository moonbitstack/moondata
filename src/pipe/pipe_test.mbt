///|
test "DataPipe lazy combinators, cache, and ephemeral immediate release" {
  let ds = @dataset.ArrayDataset::new([1, 2, 3, 4, 5, 6])
  let res = @pipe.DataPipe::from_dataset(ds.as_dataset())
    .filter(fn(x) { x % 2 == 0 })
    .map(fn(x) { x * 10 })
    .collect()
  assert_eq(res, [20, 40, 60])

  let wins = @pipe.DataPipe::from_array([1, 2, 3, 4, 5])
    .window(size=3, stride=1)
    .collect()
  assert_eq(wins, [[1, 2, 3], [2, 3, 4], [3, 4, 5]])

  let shuf1 = @pipe.DataPipe::from_array([0, 1, 2, 3, 4, 5, 6, 7])
    .shuffle_buffer(window=4, seed=12UL)
    .collect()
  let shuf2 = @pipe.DataPipe::from_array([0, 1, 2, 3, 4, 5, 6, 7])
    .shuffle_buffer(window=4, seed=12UL)
    .collect()
  assert_eq(shuf1, shuf2)
  assert_eq(shuf1.length(), 8)

  let mut sum = 0
  @pipe.DataPipe::from_array([10, 20, 30])
  .ephemeral()
  .for_each_releasing(fn(v) { sum = sum + v })
  assert_eq(sum, 60)
}

///|
test "DataLoader checkpointable mid-epoch resume matches uninterrupted run" {
  let ds = @dataset.StorageDataset::new(10, fn(i) { i * 10 }, policy=OnDemand)
  let sampler = @sample.RandomSampler::new(10, seed=99UL)
  let cfg = @pipe.LoaderConfig::resolve(
    batch_size=3,
    drop_last=false,
    load_policy=OnDemand,
    release_after_batch=true,
    seed=99UL,
  )
  let full_loader = @pipe.DataLoader::new(
    ds.as_dataset(),
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  let expected = full_loader.collect_epoch()
  assert_eq(expected.length(), 4)
  assert_eq(expected[0].length(), 3)
  assert_eq(expected[3].length(), 1)
  let mut total_sum = 0
  for b in expected {
    for x in b {
      total_sum = total_sum + x
    }
  }
  assert_eq(total_sum, 450)
  assert_eq(ds.cached_count(), 0)

  let resumable = @pipe.DataLoader::new(
    ds.as_dataset(),
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  let first = resumable.next_batch().unwrap()
  let second = resumable.next_batch().unwrap()
  let saved = resumable.state()
  let saved_json = @json.ToJson::to_json(saved)
  let restored : @pipe.LoaderState = @json.from_json(saved_json)

  let fresh = @pipe.DataLoader::new(
    ds.as_dataset(),
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  fresh.resume_from(restored)
  let rest = fresh.collect_epoch()
  let combined : Array[Array[Int32]] = [first, second]
  for b in rest {
    combined.push(b)
  }
  assert_eq(combined, expected)
}

///|
test "DataLoader with_next_batch releases transient buffer" {
  let ds = @dataset.StorageDataset::new(5, fn(i) { i + 1 }, policy=OnDemand)
  let sampler = @sample.SequentialSampler::new(5)
  let cfg = @pipe.LoaderConfig::resolve(batch_size=2, load_policy=OnDemand)
  let loader = @pipe.DataLoader::new(
    ds.as_dataset(),
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  let mut total = 0
  while true {
    let stepped = loader.with_next_batch(fn(b) {
      let mut s = 0
      for x in b {
        s = s + x
      }
      s
    })
    match stepped {
      Some(s) => total = total + s
      None => break
    }
  }
  assert_eq(total, 15)
  assert_eq(ds.cached_count(), 0)
}
