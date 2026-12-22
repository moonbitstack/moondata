///|
/// Tabular collection of equal-length named `Series`.
#derive(Eq, Debug)
pub struct DataFrame {
  cols : Array[Series]
  rows : Int32
}

///|
pub fn DataFrame::empty() -> DataFrame {
  { cols: [], rows: 0, }
}

///|
pub fn DataFrame::new(columns : Array[Series]) -> DataFrame raise Refused {
  if columns.is_empty() {
    return DataFrame::empty()
  }
  let rows = columns[0].len()
  let seen : Map[String, Bool] = Map([])
  for s in columns {
    if seen.contains(s.name()) {
      raise DuplicateColumn(s.name())
    }
    seen[s.name()] = true
    if s.len() != rows {
      raise ShapeMismatch(
        "column \"\{s.name()}\" has length \{s.len()}, expected \{rows}",
      )
    }
  }
  { cols: columns.copy(), rows, }
}

///|
pub fn DataFrame::height(self : DataFrame) -> Int32 {
  self.rows
}

///|
pub fn DataFrame::width(self : DataFrame) -> Int32 {
  self.cols.length()
}

///|
pub fn DataFrame::columns(self : DataFrame) -> Array[Series] {
  self.cols.copy()
}

///|
pub fn DataFrame::column_names(self : DataFrame) -> Array[String] {
  self.cols.map(fn(s) { s.name() })
}

///|
pub fn DataFrame::schema(self : DataFrame) -> Schema {
  Schema::new(
    self.cols.map(fn(s) {
      Field::new(s.name(), s.dtype(), nullable=s.null_count() > 0)
    }),
  )
}

///|
#alias("_[_]")
pub fn DataFrame::column(
  self : DataFrame,
  name : String,
) -> Series raise Refused {
  for s in self.cols {
    if s.name() == name {
      return s
    }
  }
  raise MissingColumn(name)
}

///|
pub fn DataFrame::select_cols(
  self : DataFrame,
  names : Array[String],
) -> DataFrame raise Refused {
  let out : Array[Series] = []
  for name in names {
    out.push(self.column(name))
  }
  DataFrame::new(out)
}

///|
pub fn DataFrame::drop(
  self : DataFrame,
  names : Array[String],
) -> DataFrame raise Refused {
  let drop_set : Map[String, Bool] = Map([])
  for n in names {
    drop_set[n] = true
  }
  let out : Array[Series] = []
  for s in self.cols {
    if !drop_set.contains(s.name()) {
      out.push(s)
    }
  }
  DataFrame::new(out)
}

///|
pub fn DataFrame::with_column(
  self : DataFrame,
  series : Series,
) -> DataFrame raise Refused {
  if !self.cols.is_empty() && series.len() != self.rows {
    raise ShapeMismatch(
      "column \"\{series.name()}\" has length \{series.len()}, expected \{self.rows}",
    )
  }
  let out : Array[Series] = []
  let mut replaced = false
  for s in self.cols {
    if s.name() == series.name() {
      out.push(series)
      replaced = true
    } else {
      out.push(s)
    }
  }
  if !replaced {
    out.push(series)
  }
  {
    cols: out,
    rows: if self.cols.is_empty() {
      series.len()
    } else {
      self.rows
    },
  }
}

///|
pub fn DataFrame::slice(
  self : DataFrame,
  offset : Int32,
  len : Int32,
) -> DataFrame {
  if self.cols.is_empty() {
    return DataFrame::empty()
  }
  let cols = self.cols.map(fn(s) { s.slice(offset, len) })
  { cols, rows: cols[0].len(), }
}

///|
pub fn DataFrame::head(self : DataFrame, n : Int32) -> DataFrame {
  self.slice(0, n)
}

///|
pub fn DataFrame::tail(self : DataFrame, n : Int32) -> DataFrame {
  let start = if n >= self.rows { 0 } else { self.rows - n }
  self.slice(start, n)
}

///|
pub fn DataFrame::take(self : DataFrame, indices : Array[Int32]) -> DataFrame {
  if self.cols.is_empty() {
    return DataFrame::empty()
  }
  let cols = self.cols.map(fn(s) { s.take(indices) })
  { cols, rows: cols[0].len(), }
}

///|
pub fn DataFrame::filter_mask(
  self : DataFrame,
  mask : Array[Bool],
) -> DataFrame raise Refused {
  if mask.length() != self.rows {
    raise ShapeMismatch("mask length \{mask.length()} != height \{self.rows}")
  }
  let indices : Array[Int32] = []
  for i, keep in mask {
    if keep {
      indices.push(i)
    }
  }
  self.take(indices)
}

///|
pub fn DataFrame::vstack(
  self : DataFrame,
  other : DataFrame,
) -> DataFrame raise Refused {
  if self.width() == 0 {
    return other
  }
  if other.width() == 0 {
    return self
  }
  if self.width() != other.width() {
    raise ShapeMismatch(
      "vstack width mismatch: \{self.width()} vs \{other.width()}",
    )
  }
  let cols : Array[Series] = []
  for i in 0..<self.cols.length() {
    let a = self.cols[i]
    let b = other.cols[i]
    if a.name() != b.name() || a.dtype() != b.dtype() {
      raise TypeMismatch(
        "vstack column mismatch at index \{i}: \{a.name()}:\{a.dtype().label()} vs \{b.name()}:\{b.dtype().label()}",
      )
    }
    let scalars : Array[Scalar] = []
    for r in 0..<a.len() {
      scalars.push(a.get(r))
    }
    for r in 0..<b.len() {
      scalars.push(b.get(r))
    }
    cols.push(Series::from_scalars(a.name(), a.dtype(), scalars))
  }
  DataFrame::new(cols)
}

///|
pub fn DataFrame::hstack(
  self : DataFrame,
  other : DataFrame,
) -> DataFrame raise Refused {
  let out : Array[Series] = self.cols.copy()
  for s in other.cols {
    out.push(s)
  }
  DataFrame::new(out)
}

///|
pub fn DataFrame::describe(self : DataFrame) -> DataFrame raise Refused {
  let stats : Array[String] = ["count", "nulls", "min", "max", "mean"]
  let out : Array[Series] = [Series::from_str("stat", stats)]
  for s in self.cols {
    let vals : Array[String] = [
      s.count().to_string(),
      s.null_count().to_string(),
      s.min().to_display(),
      s.max().to_display(),
      s.mean().to_display(),
    ]
    out.push(Series::from_str(s.name(), vals))
  }
  DataFrame::new(out)
}

///|
pub fn DataFrame::to_pretty_string(self : DataFrame) -> String {
  if self.cols.is_empty() {
    return "<empty DataFrame>"
  }
  let sb = StringBuilder()
  let headers = self.cols.map(fn(s) { "\{s.name()}(\{s.dtype().label()})" })
  sb..write_string(headers.join(" | ")).write_char('\n')
  for r in 0..<self.rows {
    let row = self.cols.map(fn(s) { s.get(r).to_display() })
    sb..write_string(row.join(" | ")).write_char('\n')
  }
  sb.to_string()
}

///|
/// Return a contiguous `@moonvec.NDArray` view of non-null floating columns.
/// For a single column delegates to `Series::as_ndarray_view` (1D); for multiple
/// non-null numeric columns returns a 2D `[rows, cols]` array.
pub fn DataFrame::as_ndarray_view(
  self : DataFrame,
  cols? : Array[String],
) -> @moonvec.NDArray raise Refused {
  let picked : Array[Series] = match cols {
    Some(names) => {
      let arr : Array[Series] = []
      for n in names {
        arr.push(self.column(n))
      }
      arr
    }
    None => self.cols
  }
  if picked.is_empty() {
    raise ShapeMismatch("cannot view empty DataFrame columns as NDArray")
  }
  if picked.length() == 1 {
    return picked[0].as_ndarray_view()
  }
  self.to_ndarray(cols?)
}

///|
/// Convert numeric columns of this `DataFrame` into a 2D `@moonvec.NDArray` of shape `[rows, cols]`.
pub fn DataFrame::to_ndarray(
  self : DataFrame,
  cols? : Array[String],
) -> @moonvec.NDArray raise Refused {
  let picked : Array[Series] = match cols {
    Some(names) => {
      let arr : Array[Series] = []
      for n in names {
        arr.push(self.column(n))
      }
      arr
    }
    None => self.cols
  }
  if picked.is_empty() || self.rows == 0 {
    raise ShapeMismatch("cannot convert empty DataFrame to 2D NDArray")
  }
  let width = picked.length()
  let buf : Array[Double] = Array(capacity=self.rows * width)
  for r in 0..<self.rows {
    for s in picked {
      if s.is_null(r) {
        raise TypeMismatch(
          "cannot convert null cell in \"\{s.name()}\" to NDArray",
        )
      }
      match s.get(r).as_f64() {
        Some(v) => buf.push(v)
        None => raise TypeMismatch("column \"\{s.name()}\" is not numeric")
      }
    }
  }
  @moonvec.from_doubles(buf, [self.rows, width]) catch {
    _ => raise Broken("moonvec from_doubles failed")
  }
}

///|
/// Construct a `DataFrame` from a 1D or 2D `@moonvec.NDArray`.
pub fn DataFrame::from_ndarray(
  names : Array[String],
  nd : @moonvec.NDArray,
) -> DataFrame raise Refused {
  let shape = nd.shape()
  let vals = nd.to_doubles() catch {
    _ => raise Malformed("moonvec conversion failed")
  }
  if shape.length() == 1 {
    if names.length() != 1 {
      raise ShapeMismatch("1D NDArray requires 1 column name")
    }
    return DataFrame::new([Series::from_f64(names[0], vals)])
  }
  if shape.length() != 2 {
    raise ShapeMismatch("expected 1D or 2D NDArray")
  }
  let rows = shape[0]
  let cols = shape[1]
  if names.length() != cols {
    raise ShapeMismatch("expected \{cols} column names, got \{names.length()}")
  }
  let series : Array[Series] = []
  for c in 0..<cols {
    let col_vals : Array[Double] = Array(capacity=rows)
    for r in 0..<rows {
      col_vals.push(vals[r * cols + c])
    }
    series.push(Series::from_f64(names[c], col_vals))
  }
  DataFrame::new(series)
}
