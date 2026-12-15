///|
test "Schema <-> moonmodel.Model round-trips all 11 DType variants" {
  let schema = @col.Schema::new([
    @col.Field::new("id", Int64, nullable=false),
    @col.Field::new("rank", Int32, nullable=true),
    @col.Field::new("score", Float64, nullable=false),
    @col.Field::new("weight", Float32, nullable=true),
    @col.Field::new("active", Bool, nullable=false),
    @col.Field::new("name", Str, nullable=true),
    @col.Field::new("day", Date, nullable=false),
    @col.Field::new("created_at", Timestamp, nullable=true),
    @col.Field::new("payload", Binary, nullable=true),
    @col.Field::new("tier", Categorical, nullable=false),
    @col.Field::new("vec", FixedList(4), nullable=true),
  ])
  let model = schema.to_model("UserRow", doc="User analytics row")
  assert_eq(model.name, "UserRow")
  assert_eq(model.doc, "User analytics row")
  assert_eq(model.required(), ["id", "score", "active", "day", "tier"])
  let recovered = @col.Schema::from_model(model)
  assert_eq(recovered, schema)
}

///|
test "Schema::from_model projects hand-authored moonmodel.Model" {
  let model = @moonmodel.Model::new("Order", [
    @moonmodel.Field::new("order_id", Int, required=true, nullable=false),
    @moonmodel.Field::new("total", Real, required=true, nullable=false),
    @moonmodel.Field::new("note", Text, required=false, nullable=true),
    @moonmodel.Field::new("paid", Bool, required=true, nullable=false),
    @moonmodel.Field::new("at", Stamp, required=true, nullable=false),
    @moonmodel.Field::new("raw", Bytes, required=false, nullable=false),
  ])
  let schema = @col.Schema::from_model(model)
  assert_eq(
    schema,
    @col.Schema::new([
      @col.Field::new("order_id", Int64, nullable=false),
      @col.Field::new("total", Float64, nullable=false),
      @col.Field::new("note", Str, nullable=true),
      @col.Field::new("paid", Bool, nullable=false),
      @col.Field::new("at", Timestamp, nullable=false),
      @col.Field::new("raw", Binary, nullable=true),
    ]),
  )
}

///|
test "Schema::from_model rejects unsupported types and duplicate fields" {
  let bad_dict = @moonmodel.Model::new("Bad", [
    @moonmodel.Field::new("meta", Dict(Text)),
  ])
  let r1 : Result[@col.Schema, @col.Refused] = Ok(
    @col.Schema::from_model(bad_dict),
  ) catch {
    e => Err(e)
  }
  assert_true(r1 is Err(TypeMismatch(_)))

  let bad_wire = @moonmodel.Model::new("BadWire", [
    @moonmodel.Field::new("tiny", Wire(@moonmodel.Layout::new(Int, bits=16))),
  ])
  let r2 : Result[@col.Schema, @col.Refused] = Ok(
    @col.Schema::from_model(bad_wire),
  ) catch {
    e => Err(e)
  }
  assert_true(r2 is Err(TypeMismatch(_)))

  let bad_list = @moonmodel.Model::new("BadList", [
    @moonmodel.Field::new(
      "tags",
      List(Text),
      check=@moonmodel.Check::new(shortest=2, longest=2),
    ),
  ])
  let r3 : Result[@col.Schema, @col.Refused] = Ok(
    @col.Schema::from_model(bad_list),
  ) catch {
    e => Err(e)
  }
  assert_true(r3 is Err(TypeMismatch(_)))

  let bad_unbounded_list = @moonmodel.Model::new("BadList2", [
    @moonmodel.Field::new("floats", List(Real)),
  ])
  let r4 : Result[@col.Schema, @col.Refused] = Ok(
    @col.Schema::from_model(bad_unbounded_list),
  ) catch {
    e => Err(e)
  }
  assert_true(r4 is Err(TypeMismatch(_)))

  let dup = @moonmodel.Model::new("Dup", [
    @moonmodel.Field::new("x", Int),
    @moonmodel.Field::new("x", Text),
  ])
  let r5 : Result[@col.Schema, @col.Refused] = Ok(@col.Schema::from_model(dup)) catch {
    e => Err(e)
  }
  assert_eq(r5, Err(DuplicateColumn("x")))
}

///|
test "DataFrame::to_model and DataFrame::validate_model check schema, dtype, and nullability" {
  let df = @col.DataFrame::new([
    @col.Series::from_i32("id", [1, 2]),
    @col.Series::from_str_opt("note", [Some("ok"), None]),
    @col.Series::from_fixed_list("emb", 2, [[1.0, 0.0], [0.0, 1.0]]),
  ])
  let model = df.to_model("Items")
  df.validate_model(model)

  let strict_model = @moonmodel.Model::new("ItemsStrict", [
    @moonmodel.Field::new(
      "id",
      Wire(@moonmodel.Layout::new(Int, bits=32)),
      required=true,
      nullable=false,
    ),
    @moonmodel.Field::new("note", Text, required=true, nullable=false),
  ])
  let null_err : Result[Unit, @col.Refused] = Ok(
    df.validate_model(strict_model),
  ) catch {
    e => Err(e)
  }
  assert_true(null_err is Err(TypeMismatch(_)))

  let wrong_type = @moonmodel.Model::new("WrongType", [
    @moonmodel.Field::new("id", Text, required=true, nullable=false),
  ])
  let type_err : Result[Unit, @col.Refused] = Ok(df.validate_model(wrong_type)) catch {
    e => Err(e)
  }
  assert_true(type_err is Err(TypeMismatch(_)))

  let missing_col = @moonmodel.Model::new("Missing", [
    @moonmodel.Field::new("absent", Int, required=true, nullable=false),
  ])
  let miss_err : Result[Unit, @col.Refused] = Ok(df.validate_model(missing_col)) catch {
    e => Err(e)
  }
  assert_eq(miss_err, Err(MissingColumn("absent")))
}
