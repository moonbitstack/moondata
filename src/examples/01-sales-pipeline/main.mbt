///|
fn main {
  let sales_csv =
    #|region,item,qty,price,note
    #|east,pen,10,2.5,ok
    #|west,book,4,15.0,ok
    #|east,book,2,15.0,ok
    #|south,pen,1,2.5,drop
    #|
  let regions_csv =
    #|region,tier
    #|east,A
    #|west,B
    #|
  let sales = @moondata.read_csv(sales_csv) catch { _ => panic() }
  let regions = @moondata.read_csv(regions_csv) catch { _ => panic() }

  let query = @moondata.LazyFrame::from_df(sales)
    .filter(@moondata.col("note").eq(@moondata.lit_str("ok")))
    .mutate([
      @moondata.col("qty")
      .cast(@moondata.DType::Float64)
      .mul(@moondata.col("price"))
      .alias_("revenue"),
    ])
    .join(@moondata.LazyFrame::from_df(regions), left_on=["region"], right_on=[
      "region",
    ])
    .summarise(["region", "tier"], [
      @moondata.col("revenue").sum().alias_("total"),
    ])
    .arrange([@moondata.SortKey::desc("total")])

  println(query.explain(optimized=true))
  let result = @moondata.collect(query) catch { _ => panic() }
  println(result.to_pretty_string())

  let ipc = @moondata.write_ipc(result, compress=true)
  let restored = @moondata.read_ipc(ipc) catch { _ => panic() }
  println("ipc bytes=\{ipc.length()} equal=\{restored == result}")
}
