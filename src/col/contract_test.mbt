///|
test "DataSchema validates multiple rules in collect_all mode" {
  let df = @col.DataFrame::new([
    @col.Series::from_i64("id", [1L, 1L, 3L]),
    @col.Series::from_f64_opt("score", [Some(120.0), None, Some(50.0)]),
    @col.Series::from_str("tier", ["gold", "bad", "silver"]),
  ])
  let schema = @col.DataSchema::from_schema(df.schema())
    .with_check("id", @col.UniqueCheck::new())
    .with_check("score", @col.RangeCheck::new(0.0, 100.0))
    .with_check("tier", @col.InSetCheck::new(["gold", "silver"]))
  let report = schema.validate(df, collect_all=true)
  assert_eq(report.is_ok(), false)
  assert_eq(report.len(), 3)
  let first_only = schema.validate(df, collect_all=false)
  assert_eq(first_only.len(), 1)
}

///|
test "Refused maps accurately to moonward ErrorClass" {
  let r1 : @col.Refused = @col.MissingColumn("x")
  assert_eq(r1.error_class(), @moonward.ErrorClass::Refused)
  let r2 : @col.Refused = @col.Exceeded(limit=10, got=20)
  assert_eq(r2.error_class(), @moonward.ErrorClass::Exceeded)
  let r3 : @col.Refused = @col.Broken("truncated")
  assert_eq(r3.error_class(), @moonward.ErrorClass::Broken)
}

///|
test "Series iter yields values in row order" {
  let s = @col.Series::from_i64("x", [10L, 20L, 30L])
  let collected = s.iter().collect()
  assert_eq(collected, [@col.I64(10L), @col.I64(20L), @col.I64(30L)])
}
