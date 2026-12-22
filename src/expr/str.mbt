///|
/// String column expression operators (`.str` namespace).
#derive(Eq, Debug)
pub(all) enum StrOp {
  Contains(String)
  StartsWith(String)
  EndsWith(String)
  Replace(String, String)
  Len
  Slice(Int32, Int32?)
}

///|
/// Calendar and clock unit used by datetime truncation and difference expressions.
#derive(Eq, Debug)
pub(all) enum DtUnit {
  Year
  Month
  Day
  Hour
  Minute
  Second
  Millisecond
}

///|
/// Date/timestamp column expression operators (`.dt` namespace).
#derive(Eq, Debug)
pub(all) enum DtOp {
  Year
  Month
  Day
  Hour
  Weekday
  Truncate(DtUnit)
}

///|
/// True for elements containing `pattern`.
pub fn Expr::str_contains(self : Expr, pattern : String) -> Expr {
  StrApply(Contains(pattern), self)
}

///|
/// True for elements beginning with `prefix`.
pub fn Expr::str_starts_with(self : Expr, prefix : String) -> Expr {
  StrApply(StartsWith(prefix), self)
}

///|
/// True for elements ending with `suffix`.
pub fn Expr::str_ends_with(self : Expr, suffix : String) -> Expr {
  StrApply(EndsWith(suffix), self)
}

///|
/// Replace all non-overlapping occurrences of `from` with `to`.
pub fn Expr::str_replace(self : Expr, from : String, to : String) -> Expr {
  StrApply(Replace(from, to), self)
}

///|
/// Unicode codepoint length of each string element.
pub fn Expr::str_len(self : Expr) -> Expr {
  StrApply(Len, self)
}

///|
/// Slice each string by Unicode codepoint offsets `[start, end)`.
pub fn Expr::str_slice(self : Expr, start : Int32, end? : Int32) -> Expr {
  StrApply(Slice(start, end), self)
}

///|
/// Extract proleptic Gregorian year from `Date` or UTC `Timestamp`.
pub fn Expr::dt_year(self : Expr) -> Expr {
  DtApply(Year, self)
}

///|
/// Extract calendar month (`1..=12`) from `Date` or UTC `Timestamp`.
pub fn Expr::dt_month(self : Expr) -> Expr {
  DtApply(Month, self)
}

///|
/// Extract day of month (`1..=31`) from `Date` or UTC `Timestamp`.
pub fn Expr::dt_day(self : Expr) -> Expr {
  DtApply(Day, self)
}

///|
/// Extract UTC hour (`0..=23`) from `Timestamp` (or `0` for `Date`).
pub fn Expr::dt_hour(self : Expr) -> Expr {
  DtApply(Hour, self)
}

///|
/// Extract ISO weekday (`1 = Monday .. 7 = Sunday`) from `Date` or UTC `Timestamp`.
pub fn Expr::dt_weekday(self : Expr) -> Expr {
  DtApply(Weekday, self)
}

///|
/// Truncate `Date` or UTC `Timestamp` down to `unit` boundary.
pub fn Expr::dt_truncate(self : Expr, unit : DtUnit) -> Expr {
  DtApply(Truncate(unit), self)
}

///|
/// Signed difference `self - other` expressed in `unit`.
pub fn Expr::dt_diff(self : Expr, other : Expr, unit~ : DtUnit = Day) -> Expr {
  DtDiff(self, other, unit)
}
