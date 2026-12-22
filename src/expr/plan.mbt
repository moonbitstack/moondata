///|
#derive(Eq, Debug)
pub(all) enum JoinHow {
  Inner
  Left
  Right
  Full
  Semi
  Anti
  Cross
}

///|
/// Temporal matching strategy for `join_asof`.
#derive(Eq, Debug)
pub(all) enum AsofStrategy {
  Backward
  Forward
  Nearest
}

///|
#derive(Eq, Debug)
pub(all) struct SortKey {
  column : String
  descending : Bool
}

///|
pub fn SortKey::asc(column : String) -> SortKey {
  { column, descending: false, }
}

///|
pub fn SortKey::desc(column : String) -> SortKey {
  { column, descending: true, }
}

///|
#derive(Eq, Debug)
pub(all) enum LogicalPlan {
  Scan(df~ : @col.DataFrame, projection~ : Array[String]?)
  Filter(input~ : LogicalPlan, predicate~ : Expr)
  Project(input~ : LogicalPlan, exprs~ : Array[Expr])
  WithColumns(input~ : LogicalPlan, exprs~ : Array[Expr])
  Sort(input~ : LogicalPlan, keys~ : Array[SortKey])
  Limit(input~ : LogicalPlan, count~ : Int32)
  Distinct(input~ : LogicalPlan, subset~ : Array[String]?)
  DropNulls(input~ : LogicalPlan, subset~ : Array[String]?)
  GroupBy(input~ : LogicalPlan, keys~ : Array[String], aggs~ : Array[Expr])
  Join(
    left~ : LogicalPlan,
    right~ : LogicalPlan,
    left_on~ : Array[String],
    right_on~ : Array[String],
    how~ : JoinHow,
    suffix~ : String,
  )
  JoinAsof(
    left~ : LogicalPlan,
    right~ : LogicalPlan,
    left_on~ : String,
    right_on~ : String,
    by~ : Array[String],
    strategy~ : AsofStrategy,
    tolerance~ : Int64?,
    suffix~ : String,
  )
  PivotWider(
    input~ : LogicalPlan,
    index~ : Array[String],
    columns~ : String,
    values~ : String,
    agg~ : AggOp,
  )
  PivotLonger(
    input~ : LogicalPlan,
    id_cols~ : Array[String],
    value_cols~ : Array[String],
    var_name~ : String,
    val_name~ : String,
  )
}

///|
/// Lazy query builder supporting both Polars and dplyr/tidyr verb names.
#derive(Eq, Debug)
pub struct LazyFrame {
  plan : LogicalPlan
}

///|
pub fn LazyFrame::from_df(df : @col.DataFrame) -> LazyFrame {
  { plan: Scan(df~, projection=None), }
}

///|
pub fn LazyFrame::plan(self : LazyFrame) -> LogicalPlan {
  self.plan
}

///|
pub fn LazyFrame::select(self : LazyFrame, exprs : Array[Expr]) -> LazyFrame {
  { plan: Project(input=self.plan, exprs~), }
}

///|
pub fn LazyFrame::filter(self : LazyFrame, predicate : Expr) -> LazyFrame {
  { plan: Filter(input=self.plan, predicate~), }
}

///|
pub fn LazyFrame::with_columns(
  self : LazyFrame,
  exprs : Array[Expr],
) -> LazyFrame {
  { plan: WithColumns(input=self.plan, exprs~), }
}

///|
pub fn LazyFrame::mutate(self : LazyFrame, exprs : Array[Expr]) -> LazyFrame {
  self.with_columns(exprs)
}

///|
pub fn LazyFrame::sort(self : LazyFrame, keys : Array[SortKey]) -> LazyFrame {
  { plan: Sort(input=self.plan, keys~), }
}

///|
pub fn LazyFrame::arrange(self : LazyFrame, keys : Array[SortKey]) -> LazyFrame {
  self.sort(keys)
}

///|
pub fn LazyFrame::limit(self : LazyFrame, count : Int32) -> LazyFrame {
  { plan: Limit(input=self.plan, count~), }
}

///|
pub fn LazyFrame::distinct(
  self : LazyFrame,
  subset? : Array[String],
) -> LazyFrame {
  { plan: Distinct(input=self.plan, subset~), }
}

///|
pub fn LazyFrame::drop_nulls(
  self : LazyFrame,
  subset? : Array[String],
) -> LazyFrame {
  { plan: DropNulls(input=self.plan, subset~), }
}

///|
pub fn LazyFrame::group_by_agg(
  self : LazyFrame,
  keys : Array[String],
  aggs : Array[Expr],
) -> LazyFrame {
  { plan: GroupBy(input=self.plan, keys~, aggs~), }
}

///|
pub fn LazyFrame::summarise(
  self : LazyFrame,
  keys : Array[String],
  aggs : Array[Expr],
) -> LazyFrame {
  self.group_by_agg(keys, aggs)
}

///|
pub fn LazyFrame::join(
  self : LazyFrame,
  other : LazyFrame,
  left_on~ : Array[String],
  right_on~ : Array[String],
  how~ : JoinHow = Inner,
  suffix~ : String = "_right",
) -> LazyFrame {
  {
    plan: Join(
      left=self.plan,
      right=other.plan,
      left_on~,
      right_on~,
      how~,
      suffix~,
    ),
  }
}

///|
/// Temporal nearest-key join matching each left row to the closest right row under `strategy`.
pub fn LazyFrame::join_asof(
  self : LazyFrame,
  other : LazyFrame,
  left_on~ : String,
  right_on~ : String,
  by~ : Array[String] = [],
  strategy~ : AsofStrategy = Backward,
  tolerance? : Int64,
  suffix~ : String = "_right",
) -> LazyFrame {
  {
    plan: JoinAsof(
      left=self.plan,
      right=other.plan,
      left_on~,
      right_on~,
      by~,
      strategy~,
      tolerance~,
      suffix~,
    ),
  }
}

///|
pub fn LazyFrame::pivot_wider(
  self : LazyFrame,
  index~ : Array[String],
  columns~ : String,
  values~ : String,
  agg~ : AggOp = Sum,
) -> LazyFrame {
  { plan: PivotWider(input=self.plan, index~, columns~, values~, agg~), }
}

///|
pub fn LazyFrame::pivot_longer(
  self : LazyFrame,
  id_cols~ : Array[String],
  value_cols~ : Array[String],
  var_name~ : String = "variable",
  val_name~ : String = "value",
) -> LazyFrame {
  {
    plan: PivotLonger(
      input=self.plan,
      id_cols~,
      value_cols~,
      var_name~,
      val_name~,
    ),
  }
}

///|
pub fn LazyFrame::melt(
  self : LazyFrame,
  id_cols~ : Array[String],
  value_cols~ : Array[String],
  var_name~ : String = "variable",
  val_name~ : String = "value",
) -> LazyFrame {
  self.pivot_longer(id_cols~, value_cols~, var_name~, val_name~)
}

///|
pub fn LazyFrame::explain(self : LazyFrame, optimized~ : Bool = true) -> String {
  let target = if optimized { optimize(self.plan) } else { self.plan }
  explain_plan(target)
}
