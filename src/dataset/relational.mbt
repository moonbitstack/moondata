///|
/// Directed primary-key to foreign-key relationship between two named entity tables.
#derive(Eq, Debug)
pub(all) struct RelationEdge {
  parent_table : String
  parent_key : String
  child_table : String
  child_key : String
  time_col : String?
}

///|
pub fn RelationEdge::new(
  parent_table : String,
  parent_key : String,
  child_table : String,
  child_key : String,
  time_col? : String,
) -> RelationEdge {
  { parent_table, parent_key, child_table, child_key, time_col, }
}

///|
/// Multi-table relational dataset with acyclic PK/FK validation (`moongraph`)
/// and strict point-in-time `cutoff_time` anti-leakage slicing.
pub struct RelationalDataset {
  tables : Map[String, CowFrame]
  table_names : Array[String]
  relations : Array[RelationEdge]
  topo : Array[String]
  fp : String
}

///|
pub fn RelationalDataset::new(
  tables : Map[String, @col.DataFrame],
  relations : Array[RelationEdge],
) -> RelationalDataset raise @col.Refused {
  let names : Array[String] = []
  let cow_tables : Map[String, CowFrame] = Map([])
  for k, v in tables {
    names.push(k)
    cow_tables[k] = CowFrame::new(v)
  }
  names.sort()
  let idx_of : Map[String, Int32] = Map([])
  let g : @moongraph.Graph[String, Unit] = @moongraph.Graph::new(directed=true)
  for i = 0; i < names.length(); i = i + 1 {
    idx_of[names[i]] = g.add_node(names[i])
  }
  for rel in relations {
    let parent_df = match tables.get(rel.parent_table) {
      Some(df) => df
      None => raise @col.MissingColumn("table \"\{rel.parent_table}\"")
    }
    let child_df = match tables.get(rel.child_table) {
      Some(df) => df
      None => raise @col.MissingColumn("table \"\{rel.child_table}\"")
    }
    let _ = parent_df.column(rel.parent_key)
    let _ = child_df.column(rel.child_key)
    match rel.time_col {
      Some(tc) => {
        let _ = child_df.column(tc)
      }
      None => ()
    }
    let u = idx_of[rel.parent_table]
    let v = idx_of[rel.child_table]
    let _ = g.add_edge(u, v, ())
  }
  let order_ids = @dag.topological_order(g) catch {
    @moongraph.Cycle(_) =>
      raise @col.Malformed("relational schema PK/FK graph contains a cycle")
    err =>
      raise @col.Malformed("relational schema graph error: \{err.to_repr()}")
  }
  let topo : Array[String] = []
  let h = Hasher::new()
  h.write_string("relational")
  for id in order_ids {
    let name = g.node_data(id)
    topo.push(name)
    h.write_string(name)
    h.write_i32(tables[name].height())
  }
  h.write_i32(relations.length())
  {
    tables: cow_tables,
    table_names: names,
    relations: relations.copy(),
    topo,
    fp: h.finish(),
  }
}

///|
#alias("_[_]")
pub fn RelationalDataset::table(
  self : RelationalDataset,
  name : String,
) -> @col.DataFrame raise @col.Refused {
  match self.tables.get(name) {
    Some(c) => c.to_frame()
    None => raise @col.MissingColumn("table \"\{name}\"")
  }
}

///|
pub fn RelationalDataset::table_names(
  self : RelationalDataset,
) -> Array[String] {
  self.table_names.copy()
}

///|
pub fn RelationalDataset::topo_order(self : RelationalDataset) -> Array[String] {
  self.topo.copy()
}

///|
pub fn RelationalDataset::relations(
  self : RelationalDataset,
) -> Array[RelationEdge] {
  self.relations.copy()
}

///|
pub fn RelationalDataset::fingerprint(self : RelationalDataset) -> String {
  self.fp
}

///|
/// Fork all entity tables via O(1) column-level COW without copying data.
pub fn RelationalDataset::fork(self : RelationalDataset) -> RelationalDataset {
  let next : Map[String, CowFrame] = Map([])
  for k, v in self.tables {
    next[k] = v.fork()
  }
  {
    tables: next,
    table_names: self.table_names.copy(),
    relations: self.relations.copy(),
    topo: self.topo.copy(),
    fp: self.fp,
  }
}

///|
/// Point-in-Time anti-leakage filter keeping strictly rows where `time <= cutoff_time`.
/// Rows with null timestamps or `time > cutoff_time` are excluded.
pub fn RelationalDataset::as_of(
  self : RelationalDataset,
  table : String,
  cutoff_time : Int64,
  time_col? : String,
) -> @col.DataFrame raise @col.Refused {
  let df = self.table(table)
  let col_name = match time_col {
    Some(n) => n
    None => {
      let mut found : String? = None
      for rel in self.relations {
        if rel.child_table == table {
          match rel.time_col {
            Some(tc) => {
              found = Some(tc)
              break
            }
            None => ()
          }
        }
      }
      match found {
        Some(n) => n
        None =>
          raise @col.MissingColumn(
            "no time_col specified or registered for table \"\{table}\"",
          )
      }
    }
  }
  let ts = df.column(col_name)
  let n = df.height()
  let mask : Array[Bool] = Array(capacity=n)
  for i = 0; i < n; i = i + 1 {
    match ts.get(i).as_i64() {
      Some(t) => mask.push(t <= cutoff_time)
      None => mask.push(false)
    }
  }
  df.filter_mask(mask)
}
