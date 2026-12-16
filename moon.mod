name = "moonbitstack/moondata"

version = "0.2.0"

readme = "README.md"

repository = "https://github.com/moonbitstack/moondata"

license = "Apache-2.0"

keywords = [
  "dataframe",
  "polars",
  "dplyr",
  "columnar",
  "lazy",
  "query-optimizer",
  "csv",
  "json",
  "ndjson",
  "ipc",
  "arrow",
  "zstd",
  "analytics",
]

description = "Columnar DataFrames, lazy expressions, query optimizer, and CSV/JSON/IPC I/O for MoonBit."

source = "src"

import {
  "moonbitstack/moonvec@0.2.1",
  "moonbitstack/mooncsv@0.0.1",
  "moonbitstack/moondb@0.4.4",
  "moonbitstack/moonvar@0.3.4",
  "moonbitstack/moondate@0.2.3",
  "moonbitstack/moonjson@0.5.3",
  "moonbitstack/moonmodel@0.2.4",
  "moonbitstack/moonzip@0.5.1",
}
