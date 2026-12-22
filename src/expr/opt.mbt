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
fn exprs_define_any(exprs : Array[Expr], cols : Array[String]) -> Bool {
  for e in exprs {
    let out = output_name(e)
    for c in cols {
      if out == c {
        return true
      }
    }
  }
  false
}

///|
fn push_filters(plan : LogicalPlan) -> LogicalPlan {
  match plan {
    Scan(..) => plan
    Filter(input~, predicate~) => {
      let pred = fold_expr(predicate)
      let opt_in = push_filters(input)
      match opt_in {
        Filter(input=inner, predicate=p1) =>
          Filter(input=inner, predicate=p1.and_(pred))
        WithColumns(input=inner, exprs~) => {
          let refs = referenced_columns(pred)
          if !exprs_define_any(exprs, refs) {
            WithColumns(
              input=push_filters(Filter(input=inner, predicate=pred)),
              exprs~,
            )
          } else {
            Filter(input=opt_in, predicate=pred)
          }
        }
        Project(input=inner, exprs~) => {
          // Push filter below Project when every referenced column is a pass-through.
          let refs = referenced_columns(pred)
          let mut passthrough = true
          for r in refs {
            let mut found = false
            for e in exprs {
              match e {
                Col(name) =>
                  if name == r {
                    found = true
                    break
                  }
                _ => ()
              }
            }
            if !found {
              passthrough = false
              break
            }
          }
          if passthrough {
            Project(
              input=push_filters(Filter(input=inner, predicate=pred)),
              exprs~,
            )
          } else {
            Filter(input=opt_in, predicate=pred)
          }
        }
        Sort(input=inner, keys~) =>
          Sort(input=push_filters(Filter(input=inner, predicate=pred)), keys~)
        _ => Filter(input=opt_in, predicate=pred)
      }
    }
    Project(input~, exprs~) =>
      Project(input=push_filters(input), exprs=exprs.map(fold_expr))
    WithColumns(input~, exprs~) =>
      WithColumns(input=push_filters(input), exprs=exprs.map(fold_expr))
    Sort(input~, keys~) => Sort(input=push_filters(input), keys~)
    Limit(input~, count~) => Limit(input=push_filters(input), count~)
    Distinct(input~, subset~) => Distinct(input=push_filters(input), subset~)
    DropNulls(input~, subset~) => DropNulls(input=push_filters(input), subset~)
    GroupBy(input~, keys~, aggs~) =>
      GroupBy(input=push_filters(input), keys~, aggs=aggs.map(fold_expr))
    Join(left~, right~, left_on~, right_on~, how~, suffix~) =>
      Join(
        left=push_filters(left),
        right=push_filters(right),
        left_on~,
        right_on~,
        how~,
        suffix~,
      )
    JoinAsof(
      left~,
      right~,
      left_on~,
      right_on~,
      by~,
      strategy~,
      tolerance~,
      suffix~,
    ) =>
      JoinAsof(
        left=push_filters(left),
        right=push_filters(right),
        left_on~,
        right_on~,
        by~,
        strategy~,
        tolerance~,
        suffix~,
      )
    PivotWider(input~, index~, columns~, values~, agg~) =>
      PivotWider(input=push_filters(input), index~, columns~, values~, agg~)
    PivotLonger(input~, id_cols~, value_cols~, var_name~, val_name~) =>
      PivotLonger(
        input=push_filters(input),
        id_cols~,
        value_cols~,
        var_name~,
        val_name~,
      )
  }
}

///|
fn add_unique(cols : Array[String], name : String) -> Unit {
  for c in cols {
    if c == name {
      return
    }
  }
  cols.push(name)
}

///|
fn prune_scan(plan : LogicalPlan, needed : Array[String]?) -> LogicalPlan {
  match plan {
    Scan(df~, ..) =>
      match needed {
        None => Scan(df~, projection=None)
        Some(req) => {
          let valid : Array[String] = []
          for name in df.column_names() {
            for r in req {
              if name == r {
                valid.push(name)
                break
              }
            }
          }
          Scan(df~, projection=Some(valid))
        }
      }
    Filter(input~, predicate~) => {
      let next_needed = match needed {
        None => None
        Some(req) => {
          let merged = req.copy()
          for c in referenced_columns(predicate) {
            add_unique(merged, c)
          }
          Some(merged)
        }
      }
      Filter(input=prune_scan(input, next_needed), predicate~)
    }
    Project(input~, exprs~) => {
      let req : Array[String] = []
      for e in exprs {
        for c in referenced_columns(e) {
          add_unique(req, c)
        }
      }
      Project(input=prune_scan(input, Some(req)), exprs~)
    }
    WithColumns(input~, exprs~) => {
      let next_needed = match needed {
        None => None
        Some(req) => {
          let merged = req.copy()
          for e in exprs {
            for c in referenced_columns(e) {
              add_unique(merged, c)
            }
          }
          Some(merged)
        }
      }
      WithColumns(input=prune_scan(input, next_needed), exprs~)
    }
    Sort(input~, keys~) => {
      let next_needed = match needed {
        None => None
        Some(req) => {
          let merged = req.copy()
          for k in keys {
            add_unique(merged, k.column)
          }
          Some(merged)
        }
      }
      Sort(input=prune_scan(input, next_needed), keys~)
    }
    Limit(input~, count~) => Limit(input=prune_scan(input, needed), count~)
    Distinct(input~, subset~) => {
      let next_needed = match (needed, subset) {
        (None, _) => None
        (Some(req), None) => Some(req)
        (Some(req), Some(sub)) => {
          let merged = req.copy()
          for c in sub {
            add_unique(merged, c)
          }
          Some(merged)
        }
      }
      Distinct(input=prune_scan(input, next_needed), subset~)
    }
    DropNulls(input~, subset~) => {
      let next_needed = match (needed, subset) {
        (None, _) => None
        (Some(req), None) => Some(req)
        (Some(req), Some(sub)) => {
          let merged = req.copy()
          for c in sub {
            add_unique(merged, c)
          }
          Some(merged)
        }
      }
      DropNulls(input=prune_scan(input, next_needed), subset~)
    }
    GroupBy(input~, keys~, aggs~) => {
      let req : Array[String] = keys.copy()
      for a in aggs {
        for c in referenced_columns(a) {
          add_unique(req, c)
        }
      }
      GroupBy(input=prune_scan(input, Some(req)), keys~, aggs~)
    }
    Join(left~, right~, left_on~, right_on~, how~, suffix~) =>
      // Keep full child projections on joins so suffix disambiguation stays exact.
      Join(
        left=prune_scan(left, None),
        right=prune_scan(right, None),
        left_on~,
        right_on~,
        how~,
        suffix~,
      )
    JoinAsof(
      left~,
      right~,
      left_on~,
      right_on~,
      by~,
      strategy~,
      tolerance~,
      suffix~,
    ) =>
      JoinAsof(
        left=prune_scan(left, None),
        right=prune_scan(right, None),
        left_on~,
        right_on~,
        by~,
        strategy~,
        tolerance~,
        suffix~,
      )
    PivotWider(input~, index~, columns~, values~, agg~) => {
      let req = index.copy()
      add_unique(req, columns)
      add_unique(req, values)
      PivotWider(
        input=prune_scan(input, Some(req)),
        index~,
        columns~,
        values~,
        agg~,
      )
    }
    PivotLonger(input~, id_cols~, value_cols~, var_name~, val_name~) => {
      let req = id_cols.copy()
      for c in value_cols {
        add_unique(req, c)
      }
      PivotLonger(
        input=prune_scan(input, Some(req)),
        id_cols~,
        value_cols~,
        var_name~,
        val_name~,
      )
    }
  }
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
pub fn explain_plan(plan : LogicalPlan) -> String {
  let sb = StringBuilder()
  explain_into(plan, 0, sb)
  sb.to_string()
}
