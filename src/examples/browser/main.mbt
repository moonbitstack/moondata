///|
let ledger_csv : String = "desk,quarter,gross,cost\nEquities,Q1,420.5,140.2\nRates,Q1,315.0,98.4\nFX,Q1,188.0,64.0\nEquities,Q2,468.0,151.0\nRates,Q2,342.5,102.5\nFX,Q2,214.0,71.5\nEquities,Q3,512.0,160.0\nRates,Q3,298.0,94.0\nFX,Q3,245.5,79.0\n"

///|
fn run_audit(
  mode : String,
  min_gross : Double,
) -> (String, String, String, Int32, Int32) raise @moondata.Refused {
  let df = @moondata.read_csv(ledger_csv)
  let base = @moondata.LazyFrame::from_df(df).filter(
    @moondata.col("gross").ge(@moondata.lit_f64(min_gross)),
  )
  let lf = match mode {
    "quarter" =>
      base
      .summarise(["quarter"], [
        @moondata.col("gross").sum().alias_("gross_sum"),
        @moondata.col("cost").sum().alias_("cost_sum"),
      ])
      .arrange([@moondata.SortKey::asc("quarter")])
    "raw" => base.arrange([@moondata.SortKey::desc("gross")])
    _ =>
      base
      .summarise(["desk"], [
        @moondata.col("gross").sum().alias_("gross_sum"),
        @moondata.col("cost").sum().alias_("cost_sum"),
      ])
      .arrange([@moondata.SortKey::desc("gross_sum")])
  }
  let raw_plan = lf.explain(optimized=false)
  let opt_plan = lf.explain(optimized=true)
  let out = @moondata.collect(lf)
  let csv_out = @moondata.write_csv(out)
  let ipc_bytes = @moondata.write_ipc(out, compress=true)
  (csv_out, raw_plan, opt_plan, out.height(), ipc_bytes.length())
}

///|
#export_name("audit_schedule")
pub fn audit_schedule(mode : String, min_gross : Double) -> String {
  let res = Ok(run_audit(mode, min_gross)) catch { e => Err(e) }
  match res {
    Err(e) => {
      let j : Json = {
        "ok": Json::boolean(false),
        "error": Json::string(e.message()),
      }
      j.stringify()
    }
    Ok((csv_out, raw_plan, opt_plan, rows, ipc_len)) => {
      let j : Json = {
        "ok": Json::boolean(true),
        "csv": Json::string(csv_out),
        "rawPlan": Json::string(raw_plan),
        "optPlan": Json::string(opt_plan),
        "rows": Json::number(rows.to_double()),
        "ipcBytes": Json::number(ipc_len.to_double()),
      }
      j.stringify()
    }
  }
}
