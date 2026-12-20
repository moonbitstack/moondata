///|
test "SequentialSampler, RandomSampler, and DistributedSampler disjointness" {
  let seq = @sample.SequentialSampler::new(5)
  assert_eq(@sample.Sampler::sample_indices(seq, 0), [0, 1, 2, 3, 4])

  let rs = @sample.RandomSampler::new(10, seed=7UL)
  assert_eq(
    @sample.Sampler::sample_indices(rs, 0),
    @sample.Sampler::sample_indices(rs, 0),
  )
  assert_true(
    @sample.Sampler::sample_indices(rs, 0) !=
    @sample.Sampler::sample_indices(rs, 1),
  )

  let seen : Map[Int32, Bool] = Map([])
  for r = 0; r < 3; r = r + 1 {
    let ds = @sample.DistributedSampler::new(
      11,
      num_replicas=3,
      rank=r,
      shuffle=true,
      seed=5UL,
    )
    for idx in @sample.Sampler::sample_indices(ds, 0) {
      assert_false(seen.contains(idx))
      seen[idx] = true
    }
  }
  assert_eq(seen.length(), 11)
}

///|
test "WeightedRandomSampler, StratifiedBatchSampler, and BucketByLengthSampler" {
  let ws = @sample.WeightedRandomSampler::new(
    [0.0, 1.0, 0.0],
    num_samples=5,
    seed=1UL,
  )
  let drawn = @sample.Sampler::sample_indices(ws, 0)
  for x in drawn {
    assert_eq(x, 1)
  }
  let iw = ws.importance_weights(drawn[:])
  assert_eq(iw.length(), 5)

  let labels : Array[Int32] = [0, 0, 0, 1, 1, 1]
  let sb = @sample.StratifiedBatchSampler::new(
    labels[:],
    batch_size=2,
    seed=2UL,
  )
  let batches = @sample.BatchSampler::sample_batches(sb, 0)
  assert_eq(batches.length(), 3)
  for b in batches {
    assert_true(labels[b[0]] != labels[b[1]])
  }

  let lens : Array[Int32] = [100, 10, 99, 11, 101, 12, 98, 13]
  let bb = @sample.BucketByLengthSampler::new(
    lens[:],
    batch_size=4,
    bucket_mult=2,
    seed=3UL,
  )
  let bbs = @sample.BatchSampler::sample_batches(bb, 0)
  assert_eq(bbs.length(), 2)
  for b in bbs {
    let mut mn = lens[b[0]]
    let mut mx = lens[b[0]]
    for idx in b {
      if lens[idx] < mn {
        mn = lens[idx]
      }
      if lens[idx] > mx {
        mx = lens[idx]
      }
    }
    assert_true(mx - mn <= 5)
  }
}

///|
test "EpisodicSampler generates disjoint N-way K-shot + Q-query tasks" {
  let labels : Array[Int32] = [0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2]
  let es = @sample.EpisodicSampler::new(
    labels[:],
    n_way=2,
    k_shot=2,
    q_query=2,
    episodes=3,
    seed=19UL,
  )
  let tasks = es.sample_episodes(0)
  assert_eq(tasks.length(), 3)
  for t in tasks {
    assert_eq(t.classes.length(), 2)
    assert_eq(t.support.length(), 4)
    assert_eq(t.query.length(), 4)
    let sup : Map[Int32, Bool] = Map([])
    for i in t.support {
      sup[i] = true
    }
    for q in t.query {
      assert_false(sup.contains(q))
    }
  }
}
