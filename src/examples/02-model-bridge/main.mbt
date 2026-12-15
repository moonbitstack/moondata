// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
fn main {
  try {
    // 1. Schema <-> moonmodel.Model round-trip
    let schema = @col.Schema::new([
      @col.Field::new("id", Int64, nullable=false),
      @col.Field::new("name", Str, nullable=true),
      @col.Field::new("emb", FixedList(2), nullable=false),
    ])
    let model = schema.to_model("ItemRow", doc="Analytics item row")
    let recovered = @col.Schema::from_model(model)
    println("schema roundtrip: \{recovered == schema}")

    // 2. DataFrame::to_model and DataFrame::validate_model
    let df = @col.DataFrame::new([
      @col.Series::from_i64("id", [1L, 2L]),
      @col.Series::from_str_opt("name", [Some("alpha"), None]),
      @col.Series::from_fixed_list("emb", 2, [[1.0, 0.0], [0.0, 1.0]]),
    ])
    let df_model = df.to_model("ItemRow")
    df.validate_model(df_model)
    println("validate_model ok: rows=\{df.height()} cols=\{df.width()}")

    // 3. Hand-authored moonmodel.Model check
    let strict = @moonmodel.Model::new("ItemStrict", [
      @moonmodel.Field::new("id", Int, required=true, nullable=false),
      @moonmodel.Field::new("name", Text, required=false, nullable=true),
      @moonmodel.Field::new(
        "emb",
        List(Real),
        required=true,
        nullable=false,
        check=@moonmodel.Check::new(shortest=2, longest=2),
      ),
    ])
    df.validate_model(strict)
    println("strict validate_model ok")
  } catch {
    _ => println("error: model validation failed")
  }
}
