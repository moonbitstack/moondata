///|
#derive(Eq, Debug)
pub(all) enum BinOp {
  Add
  Sub
  Mul
  Div
  Eq
  Ne
  Lt
  Le
  Gt
  Ge
  And
  Or
}

///|
#derive(Eq, Debug)
pub(all) enum UnaryOp {
  Neg
  Not
  IsNull
  IsNotNull
  Abs
}

///|
#derive(Eq, Debug)
pub(all) enum AggOp {
  Sum
  Mean
  Min
  Max
  Count
  NUnique
  Std
  First
  Last
}

///|
/// Lazy column expression AST (Polars / dplyr style).
#derive(Eq, Debug)
pub(all) enum Expr {
  Col(String)
  Lit(@col.Scalar)
  Unary(UnaryOp, Expr)
  Binary(BinOp, Expr, Expr)
  Cast(Expr, @col.DType)
  Alias(Expr, String)
  FillNull(Expr, Expr)
  When(cond~ : Expr, then_expr~ : Expr, otherwise_expr~ : Expr)
  Agg(AggOp, Expr)
  RollingMean(Expr, Int32)
  RollingSum(Expr, Int32)
  Shift(Expr, Int32)
  Rank(Expr)
  Over(Expr, Array[String])
  StrApply(StrOp, Expr)
  DtApply(DtOp, Expr)
  DtDiff(Expr, Expr, DtUnit)
}

///|
pub fn col(name : String) -> Expr {
  Col(name)
}

///|
pub fn lit_i64(value : Int64) -> Expr {
  Lit(@col.I64(value))
}

///|
pub fn lit_f64(value : Double) -> Expr {
  Lit(@col.F64(value))
}

///|
pub fn lit_bool(value : Bool) -> Expr {
  Lit(@col.Bool(value))
}

///|
pub fn lit_str(value : String) -> Expr {
  Lit(@col.Str(value))
}

///|
pub fn lit_null() -> Expr {
  Lit(@col.Null)
}

///|
pub fn when(cond : Expr, then_expr~ : Expr, otherwise_expr~ : Expr) -> Expr {
  When(cond~, then_expr~, otherwise_expr~)
}

///|
pub fn Expr::add(self : Expr, other : Expr) -> Expr {
  Binary(Add, self, other)
}

///|
pub fn Expr::sub(self : Expr, other : Expr) -> Expr {
  Binary(Sub, self, other)
}

///|
pub fn Expr::mul(self : Expr, other : Expr) -> Expr {
  Binary(Mul, self, other)
}

///|
pub fn Expr::div(self : Expr, other : Expr) -> Expr {
  Binary(Div, self, other)
}

///|
pub fn Expr::eq(self : Expr, other : Expr) -> Expr {
  Binary(Eq, self, other)
}

///|
pub fn Expr::ne(self : Expr, other : Expr) -> Expr {
  Binary(Ne, self, other)
}

///|
pub fn Expr::lt(self : Expr, other : Expr) -> Expr {
  Binary(Lt, self, other)
}

///|
pub fn Expr::le(self : Expr, other : Expr) -> Expr {
  Binary(Le, self, other)
}

///|
pub fn Expr::gt(self : Expr, other : Expr) -> Expr {
  Binary(Gt, self, other)
}

///|
pub fn Expr::ge(self : Expr, other : Expr) -> Expr {
  Binary(Ge, self, other)
}

///|
pub fn Expr::and_(self : Expr, other : Expr) -> Expr {
  Binary(And, self, other)
}

///|
pub fn Expr::or_(self : Expr, other : Expr) -> Expr {
  Binary(Or, self, other)
}

///|
pub fn Expr::neg(self : Expr) -> Expr {
  Unary(Neg, self)
}

///|
pub fn Expr::not_(self : Expr) -> Expr {
  Unary(Not, self)
}

///|
pub fn Expr::abs(self : Expr) -> Expr {
  Unary(Abs, self)
}

///|
pub fn Expr::is_null(self : Expr) -> Expr {
  Unary(IsNull, self)
}

///|
pub fn Expr::is_not_null(self : Expr) -> Expr {
  Unary(IsNotNull, self)
}

///|
pub fn Expr::cast(self : Expr, dtype : @col.DType) -> Expr {
  Cast(self, dtype)
}

///|
pub fn Expr::alias_(self : Expr, name : String) -> Expr {
  Alias(self, name)
}

///|
pub fn Expr::fill_null(self : Expr, value : Expr) -> Expr {
  FillNull(self, value)
}

///|
pub fn Expr::sum(self : Expr) -> Expr {
  Agg(Sum, self)
}

///|
pub fn Expr::mean(self : Expr) -> Expr {
  Agg(Mean, self)
}

///|
pub fn Expr::min(self : Expr) -> Expr {
  Agg(Min, self)
}

///|
pub fn Expr::max(self : Expr) -> Expr {
  Agg(Max, self)
}

///|
pub fn Expr::count(self : Expr) -> Expr {
  Agg(Count, self)
}

///|
pub fn Expr::n_unique(self : Expr) -> Expr {
  Agg(NUnique, self)
}

///|
pub fn Expr::std(self : Expr) -> Expr {
  Agg(Std, self)
}

///|
pub fn Expr::first(self : Expr) -> Expr {
  Agg(First, self)
}

///|
pub fn Expr::last(self : Expr) -> Expr {
  Agg(Last, self)
}

///|
pub fn Expr::rolling_mean(self : Expr, window : Int32) -> Expr {
  RollingMean(self, window)
}

///|
pub fn Expr::rolling_sum(self : Expr, window : Int32) -> Expr {
  RollingSum(self, window)
}

///|
pub fn Expr::shift(self : Expr, offset : Int32) -> Expr {
  Shift(self, offset)
}

///|
pub fn Expr::rank(self : Expr) -> Expr {
  Rank(self)
}

///|
pub fn Expr::over(self : Expr, partition_by : Array[String]) -> Expr {
  Over(self, partition_by)
}

///|
pub fn output_name(expr : Expr) -> String {
  match expr {
    Col(name) => name
    Lit(_) => "literal"
    Unary(_, inner) => output_name(inner)
    Binary(_, left, _) => output_name(left)
    Cast(inner, _) => output_name(inner)
    Alias(_, name) => name
    FillNull(inner, _) => output_name(inner)
    When(then_expr~, ..) => output_name(then_expr)
    Agg(_, inner) => output_name(inner)
    RollingMean(inner, _) => output_name(inner)
    RollingSum(inner, _) => output_name(inner)
    Shift(inner, _) => output_name(inner)
    Rank(inner) => output_name(inner)
    Over(inner, _) => output_name(inner)
    StrApply(_, inner) => output_name(inner)
    DtApply(_, inner) => output_name(inner)
    DtDiff(left, _, _) => output_name(left)
  }
}

///|
fn collect_cols(
  expr : Expr,
  seen : Map[String, Bool],
  out : Array[String],
) -> Unit {
  match expr {
    Col(name) =>
      if !seen.contains(name) {
        seen[name] = true
        out.push(name)
      }
    Lit(_) => ()
    Unary(_, inner)
    | Cast(inner, _)
    | Alias(inner, _)
    | Agg(_, inner)
    | RollingMean(inner, _)
    | RollingSum(inner, _)
    | Shift(inner, _)
    | Rank(inner)
    | StrApply(_, inner)
    | DtApply(_, inner) => collect_cols(inner, seen, out)
    Binary(_, left, right) | FillNull(left, right) | DtDiff(left, right, _) => {
      collect_cols(left, seen, out)
      collect_cols(right, seen, out)
    }
    When(cond~, then_expr~, otherwise_expr~) => {
      collect_cols(cond, seen, out)
      collect_cols(then_expr, seen, out)
      collect_cols(otherwise_expr, seen, out)
    }
    Over(inner, part) => {
      collect_cols(inner, seen, out)
      for c in part {
        if !seen.contains(c) {
          seen[c] = true
          out.push(c)
        }
      }
    }
  }
}

///|
pub fn referenced_columns(expr : Expr) -> Array[String] {
  let seen : Map[String, Bool] = Map([])
  let out : Array[String] = []
  collect_cols(expr, seen, out)
  out
}
