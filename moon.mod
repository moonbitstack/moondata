name = "moonbitstack/moondata"

version = "0.0.1"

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
  "moonbitstack/moonvec@0.1.0",
  "moonbitstack/moonvar@0.3.2",
  "moonbitstack/moondate@0.2.2",
  "moonbitstack/moonjson@0.5.2",
  "moonbitstack/moonzip@0.5.0",
}
