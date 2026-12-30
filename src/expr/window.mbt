///|
/// Boundary closure convention for dynamic temporal windows (`Polars` `closed`).
#derive(Eq, Debug)
pub(all) enum ClosedSide {
  Left
  Right
  Both
  Neither
}

///|
/// SQL:2023 window frame boundary specification.
#derive(Eq, Debug)
pub(all) enum WindowBound {
  UnboundedPreceding
  Preceding(Int64)
  CurrentRow
  Following(Int64)
  UnboundedFollowing
}

///|
/// SQL:2023 window frame mode over row offsets or order-key value ranges.
#derive(Eq, Debug)
pub(all) enum WindowFrame {
  RowsBetween(WindowBound, WindowBound)
  RangeBetween(WindowBound, WindowBound)
}
