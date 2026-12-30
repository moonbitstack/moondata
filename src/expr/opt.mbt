///|
/// Fold constant sub-expressions (`Lit + Lit`, `Not(Lit)`, etc.).
pub fn fold_expr(expr : Expr) -> Expr {
  match expr {
    Col(_) | Lit(_) => expr
    Unary(op, inner) => {
      let folded = fold_expr(inner)
      match (op, folded) {
        (Neg, Lit(@col.I64(v))) => Lit(@col.I64(-v))
        (Neg, Lit(@col.F64(v))) => Lit(@col.F64(-v))
        (Not, Lit(@col.Bool(b))) => Lit(@col.Bool(!b))
        (Abs, Lit(@col.I64(v))) => Lit(@col.I64(if v < 0L { -v } else { v }))
        (Abs, Lit(@col.F64(v))) => Lit(@col.F64(if v < 0.0 { -v } else { v }))
        (IsNull, Lit(@col.Null)) => Lit(@col.Bool(true))
        (IsNull, Lit(_)) => Lit(@col.Bool(false))
        (IsNotNull, Lit(@col.Null)) => Lit(@col.Bool(false))
        (IsNotNull, Lit(_)) => Lit(@col.Bool(true))
        _ => Unary(op, folded)
      }
    }
    Binary(op, left, right) => {
      let fl = fold_expr(left)
      let fr = fold_expr(right)
      match (op, fl, fr) {
        (Add, Lit(@col.I64(a)), Lit(@col.I64(b))) => Lit(@col.I64(a + b))
        (Sub, Lit(@col.I64(a)), Lit(@col.I64(b))) => Lit(@col.I64(a - b))
        (Mul, Lit(@col.I64(a)), Lit(@col.I64(b))) => Lit(@col.I64(a * b))
        (Add, Lit(@col.F64(a)), Lit(@col.F64(b))) => Lit(@col.F64(a + b))
        (Sub, Lit(@col.F64(a)), Lit(@col.F64(b))) => Lit(@col.F64(a - b))
        (Mul, Lit(@col.F64(a)), Lit(@col.F64(b))) => Lit(@col.F64(a * b))
        (Div, Lit(@col.F64(a)), Lit(@col.F64(b))) =>
          if b != 0.0 {
            Lit(@col.F64(a / b))
          } else {
            Binary(op, fl, fr)
          }
        (And, Lit(@col.Bool(a)), Lit(@col.Bool(b))) => Lit(@col.Bool(a && b))
        (Or, Lit(@col.Bool(a)), Lit(@col.Bool(b))) => Lit(@col.Bool(a || b))
        (Eq, Lit(a), Lit(b)) => Lit(@col.Bool(a == b))
        (Ne, Lit(a), Lit(b)) => Lit(@col.Bool(a != b))
        (Lt, Lit(a), Lit(b)) => Lit(@col.Bool(a.compare(b) < 0))
        (Le, Lit(a), Lit(b)) => Lit(@col.Bool(a.compare(b) <= 0))
        (Gt, Lit(a), Lit(b)) => Lit(@col.Bool(a.compare(b) > 0))
        (Ge, Lit(a), Lit(b)) => Lit(@col.Bool(a.compare(b) >= 0))
        _ => Binary(op, fl, fr)
      }
    }
    Cast(inner, dtype) => Cast(fold_expr(inner), dtype)
    Alias(inner, name) => Alias(fold_expr(inner), name)
    FillNull(inner, value) => FillNull(fold_expr(inner), fold_expr(value))
    When(cond~, then_expr~, otherwise_expr~) =>
      When(
        cond=fold_expr(cond),
        then_expr=fold_expr(then_expr),
        otherwise_expr=fold_expr(otherwise_expr),
      )
    Agg(op, inner) => Agg(op, fold_expr(inner))
    RollingMean(inner, w) => RollingMean(fold_expr(inner), w)
    RollingSum(inner, w) => RollingSum(fold_expr(inner), w)
    Shift(inner, off) => Shift(fold_expr(inner), off)
    Rank(inner) => Rank(fold_expr(inner))
    Over(inner, part) => Over(fold_expr(inner), part)
    StrApply(op, inner) => StrApply(op, fold_expr(inner))
    DtApply(op, inner) => DtApply(op, fold_expr(inner))
    DtDiff(l, r, unit) => DtDiff(fold_expr(l), fold_expr(r), unit)
  }
}

///|
fn expr_contains_window(expr : Expr) -> Bool {
  match expr {
    Col(_) | Lit(_) => false
    RollingMean(_, _) | RollingSum(_, _) | Shift(_, _) | Rank(_) | Over(_, _) =>
      true
    Unary(_, inner)
    | Cast(inner, _)
    | Alias(inner, _)
    | Agg(_, inner)
    | StrApply(_, inner)
    | DtApply(_, inner) => expr_contains_window(inner)
    Binary(_, l, r) | FillNull(l, r) | DtDiff(l, r, _) =>
      expr_contains_window(l) || expr_contains_window(r)
    When(cond~, then_expr~, otherwise_expr~) =>
      expr_contains_window(cond) ||
      expr_contains_window(then_expr) ||
      expr_contains_window(otherwise_expr)
  }
}

///|
fn unary_tag(op : UnaryOp) -> String {
  match op {
    Neg => "neg"
    Not => "not"
    IsNull => "isnull"
    IsNotNull => "isnotnull"
    Abs => "abs"
  }
}

///|
fn bin_tag(op : BinOp) -> String {
  match op {
    Add => "+"
    Sub => "-"
    Mul => "*"
    Div => "/"
    Eq => "=="
    Ne => "!="
    Lt => "<"
    Le => "<="
    Gt => ">"
    Ge => ">="
    And => "&&"
    Or => "||"
  }
}

///|
fn agg_tag(op : AggOp) -> String {
  match op {
    Sum => "sum"
    Mean => "mean"
    Min => "min"
    Max => "max"
    Count => "count"
    NUnique => "nunique"
    Std => "std"
    First => "first"
    Last => "last"
  }
}

///|
fn str_tag(op : StrOp) -> String {
  match op {
    Contains(p) => "contains(\{p})"
    StartsWith(p) => "starts(\{p})"
    EndsWith(s) => "ends(\{s})"
    Replace(a, b) => "replace(\{a},\{b})"
    Len => "len"
    Slice(a, b) =>
      match b {
        Some(e) => "slice(\{a},\{e})"
        None => "slice(\{a},)"
      }
  }
}

///|
fn unit_tag(u : DtUnit) -> String {
  match u {
    Year => "y"
    Month => "mo"
    Day => "d"
    Hour => "h"
    Minute => "mi"
    Second => "s"
    Millisecond => "ms"
  }
}

///|
fn dt_tag(op : DtOp) -> String {
  match op {
    Year => "y"
    Month => "mo"
    Day => "d"
    Hour => "h"
    Weekday => "wd"
    Truncate(u) => "trunc(\{unit_tag(u)})"
  }
}

///|
/// Structural key for common-subexpression elimination (CSE).
pub fn expr_key(expr : Expr) -> String {
  match expr {
    Col(n) => "c:\{n}"
    Lit(s) => "l:\{s.to_display()}"
    Unary(op, i) => "u:\{unary_tag(op)}(\{expr_key(i)})"
    Binary(op, l, r) => "b:\{bin_tag(op)}(\{expr_key(l)},\{expr_key(r)})"
    Cast(i, dt) => "cast:\{dt.label()}(\{expr_key(i)})"
    Alias(i, n) => "alias:\{n}(\{expr_key(i)})"
    FillNull(i, v) => "fn(\{expr_key(i)},\{expr_key(v)})"
    When(cond~, then_expr~, otherwise_expr~) =>
      "w(\{expr_key(cond)},\{expr_key(then_expr)},\{expr_key(otherwise_expr)})"
    Agg(op, i) => "agg:\{agg_tag(op)}(\{expr_key(i)})"
    RollingMean(i, w) => "rm:\{w}(\{expr_key(i)})"
    RollingSum(i, w) => "rs:\{w}(\{expr_key(i)})"
    Shift(i, o) => "sh:\{o}(\{expr_key(i)})"
    Rank(i) => "rk(\{expr_key(i)})"
    Over(i, ps) => "ov:\{ps.join(",")}(\{expr_key(i)})"
    StrApply(op, i) => "str:\{str_tag(op)}(\{expr_key(i)})"
    DtApply(op, i) => "dt:\{dt_tag(op)}(\{expr_key(i)})"
    DtDiff(l, r, u) => "dtd:\{unit_tag(u)}(\{expr_key(l)},\{expr_key(r)})"
  }
}

///|
/// Deduplicate structurally identical sub-expressions inside a projection list.
/// Returns `(unique_exprs, aliases_count)`.
pub fn count_common_exprs(exprs : Array[Expr]) -> Int32 {
  let seen : Map[String, Bool] = Map([])
  let mut dups = 0
  for e in exprs {
    let inner = match e {
      Alias(x, _) => x
      other => other
    }
    let k = expr_key(inner)
    if seen.contains(k) {
      dups = dups + 1
    } else {
      seen[k] = true
    }
  }
  dups
}

///|
/// Optimize a logical query plan (constant folding, predicate fusion/pushdown,
/// and projection pruning onto `Scan`).
pub fn optimize(plan : LogicalPlan) -> LogicalPlan {
  let _ = expr_contains_window
  prune_scan(push_filters(plan), None)
}

///|
fn explain_into(plan : LogicalPlan, depth : Int32, sb : StringBuilder) -> Unit {
  for _ in 0..<depth {
    sb.write_string("  ")
  }
  match plan {
    Scan(df~, projection~) => {
      let cols = match projection {
        Some(p) => p.join(", ")
        None => df.column_names().join(", ")
      }
      sb
      ..write_string("Scan[rows=\{df.height()}, cols=(\{cols})]")
      .write_char('\n')
    }
    Filter(input~, predicate~) => {
      let refs = referenced_columns(predicate).join(", ")
      sb..write_string("Filter[refs=(\{refs})]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    Project(input~, exprs~) => {
      let names = exprs.map(output_name).join(", ")
      sb..write_string("Project[\{names}]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    WithColumns(input~, exprs~) => {
      let names = exprs.map(output_name).join(", ")
      sb..write_string("WithColumns[\{names}]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    Sort(input~, keys~) => {
      let desc = keys.map(fn(k) { k.column }).join(", ")
      sb..write_string("Sort[\{desc}]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    Limit(input~, count~) => {
      sb..write_string("Limit[\{count}]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    Distinct(input~, ..) => {
      sb..write_string("Distinct").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    DropNulls(input~, ..) => {
      sb..write_string("DropNulls").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    GroupBy(input~, keys~, aggs~) => {
      let k = keys.join(", ")
      let a = aggs.map(output_name).join(", ")
      sb..write_string("GroupBy[keys=(\{k}), aggs=(\{a})]").write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    Join(left~, right~, left_on~, right_on~, ..) => {
      sb
      ..write_string(
        "Join[left=(\{left_on.join(", ")}), right=(\{right_on.join(", ")})]",
      )
      .write_char('\n')
      explain_into(left, depth + 1, sb)
      explain_into(right, depth + 1, sb)
    }
    JoinAsof(left~, right~, left_on~, right_on~, by~, strategy~, ..) => {
      let stag = match strategy {
        Backward => "Backward"
        Forward => "Forward"
        Nearest => "Nearest"
      }
      sb
      ..write_string(
        "JoinAsof[left=\{left_on}, right=\{right_on}, by=(\{by.join(", ")}), strategy=\{stag}]",
      )
      .write_char('\n')
      explain_into(left, depth + 1, sb)
      explain_into(right, depth + 1, sb)
    }
    PivotWider(input~, index~, columns~, values~, ..) => {
      sb
      ..write_string(
        "PivotWider[index=(\{index.join(", ")}), cols=\{columns}, vals=\{values}]",
      )
      .write_char('\n')
      explain_into(input, depth + 1, sb)
    }
    PivotLonger(input~, id_cols~, value_cols~, ..) => {
      sb
      ..write_string(
        "PivotLonger[id=(\{id_cols.join(", ")}), vals=(\{value_cols.join(", ")})]",
      )
      .write_char('\n')
      explain_into(input, depth + 1, sb)
    }
  }
}

///|
/// Format a human-readable indented tree for a logical query plan.
pub fn explain_plan(plan : LogicalPlan) -> String {
  let sb = StringBuilder()
  explain_into(plan, 0, sb)
  sb.to_string()
}
