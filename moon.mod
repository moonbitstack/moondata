name = "moonbitstack/moondata"

version = "0.2.1"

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
  "moonbitstack/moonvec@0.2.2",
  "moonbitstack/mooncsv@0.1.0",
  "moonbitstack/moondb@0.4.5",
  "moonbitstack/moonvar@0.3.4",
  "moonbitstack/moondate@0.2.3",
  "moonbitstack/moonjson@0.5.3",
  "moonbitstack/moonmodel@0.2.5",
  "moonbitstack/moonzip@0.5.2",
}
