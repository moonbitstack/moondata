name = "moonbitstack/moondata"

version = "0.3.3"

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
  "moonbitstack/moonvec@0.2.6",
  "moonbitstack/mooncsv@0.2.2",
  "moonbitstack/moondb@0.5.2",
  "moonbitstack/moonvar@0.4.0",
  "moonbitstack/moondate@0.3.0",
  "moonbitstack/moonjson@0.6.1",
  "moonbitstack/moonknob@0.4.0",
  "moonbitstack/moonmodel@0.4.0",
  "moonbitstack/moonzip@0.7.1",
  "moonbitstack/moonrand@0.3.1",
  "moonbitstack/moongraph@0.4.1",
  "moonbitstack/moondask@0.1.7",
}
