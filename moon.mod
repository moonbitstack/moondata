name = "moonbitstack/moondata"

version = "0.3.4"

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
  "parquet",
  "asof",
  "streaming",
  "zstd",
  "analytics",
]

description = "Columnar DataFrames, lazy expressions, query optimizer, and CSV/JSON/IPC I/O for MoonBit."

source = "src"

import {
  "moonbitstack/moonvec@0.2.7",
  "moonbitstack/mooncsv@0.3.0",
  "moonbitstack/moondb@0.5.3",
  "moonbitstack/moonvar@0.5.0",
  "moonbitstack/moondate@0.4.0",
  "moonbitstack/moonjson@0.7.0",
  "moonbitstack/moonknob@0.4.0",
  "moonbitstack/moonmodel@0.4.1",
  "moonbitstack/moonzip@0.8.1",
  "moonbitstack/moonrand@0.4.0",
  "moonbitstack/moongraph@0.4.2",
  "moonbitstack/moondask@0.1.8",
}
