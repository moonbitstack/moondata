///|
struct AddOneTransform {}

///|
impl @pipe.FrameTransform for AddOneTransform with fn transform_frame(
  _self,
  df : @col.DataFrame,
) -> @col.DataFrame raise @col.Refused {
  let s = df.column("x")
  let vals : Array[Double] = []
  for i = 0; i < s.len(); i = i + 1 {
    vals.push(s.get(i).as_f64().unwrap_or(0.0) + 1.0)
  }
  df.with_column(@col.Series::from_f64("x", vals))
}

///|
test "DT16 DataPipe map_batch apply_transform zip concat interleave" {
  let p1 = @pipe.DataPipe::from_array([1, 2, 3, 4, 5])
  let batched = p1.map_batch(2, fn(b) {
    let mut s = 0
    for v in b {
      s = s + v
    }
    [s]
  })
  assert_eq(batched.collect(), [3, 7, 5])

  let p2 = @pipe.DataPipe::from_array([10, 20, 30])
  assert_eq(p1.zip(p2).collect(), [(1, 10), (2, 20), (3, 30)])
  assert_eq(
    @pipe.DataPipe::from_array([1, 2])
    .concat(@pipe.DataPipe::from_array([3, 4]))
    .collect(),
    [1, 2, 3, 4],
  )
  assert_eq(
    @pipe.DataPipe::from_array([1, 3, 5])
    .interleave(@pipe.DataPipe::from_array([2, 4]))
    .collect(),
    [1, 2, 3, 4, 5],
  )

  let df = @col.DataFrame::new([@col.Series::from_f64("x", [1.0, 2.0])])
  let tx = @pipe.DataPipe::from_array([df])
    .apply_transform(AddOneTransform::{ })
    .collect()
  assert_eq(tx[0].column("x").get(0), @col.F64(2.0))
  assert_eq(tx[0].column("x").get(1), @col.F64(3.0))
}

///|
test "DT17 DataLoader workers prefetch checkpoint resume bit-identical" {
  let items : Array[Int32] = []
  for i = 0; i < 25; i = i + 1 {
    items.push(i)
  }
  let ds = @dataset.ArrayDataset::new(items).as_dataset()
  let sampler = @sample.RandomSampler::new(ds.length(), seed=42UL)
  let cfg = @pipe.LoaderConfig::resolve(
    batch_size=4,
    workers=4,
    prefetch=3,
    seed=42UL,
  )

  let full_loader = @pipe.DataLoader::new(
    ds,
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  let full = full_loader.collect_epoch()

  let split_loader = @pipe.DataLoader::new(
    ds,
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  let first_two : Array[Array[Int32]] = []
  first_two.push(split_loader.next_batch().unwrap())
  first_two.push(split_loader.next_batch().unwrap())
  let saved = split_loader.state()
  assert_eq(saved.batch_index, 2)
  assert_eq(saved.cursor, 8)

  let resumed = @pipe.DataLoader::new(
    ds,
    sampler,
    @pipe.identity_collate(),
    config=cfg,
  )
  resumed.resume_from(saved)
  let rest = resumed.collect_epoch()
  let combined : Array[Array[Int32]] = []
  for b in first_two {
    combined.push(b)
  }
  for b in rest {
    combined.push(b)
  }
  assert_eq(combined, full)
}
