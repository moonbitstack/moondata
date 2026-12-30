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
fn add_unique(cols : Array[String], name : String) -> Unit {
  for c in cols {
    if c == name {
      return
    }
  }
  cols.push(name)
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
        GroupBy(input=inner, keys~, aggs~) => {
          let refs = referenced_columns(pred)
          let only_keys = refs.iter().all(fn(r) { keys.contains(r) })
          if only_keys && !refs.is_empty() {
            GroupBy(
              input=push_filters(Filter(input=inner, predicate=pred)),
              keys~,
              aggs~,
            )
          } else {
            Filter(input=opt_in, predicate=pred)
          }
        }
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
