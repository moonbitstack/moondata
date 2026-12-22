name = "moonbitstack/moondata"

version = "0.3.2"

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
  "moonbitstack/moonvec@0.2.5",
  "moonbitstack/mooncsv@0.1.2",
  "moonbitstack/moondb@0.4.6",
  "moonbitstack/moonvar@0.3.5",
  "moonbitstack/moondate@0.2.3",
  "moonbitstack/moonjson@0.5.5",
  "moonbitstack/moonknob@0.3.1",
  "moonbitstack/moonmodel@0.2.6",
  "moonbitstack/moonzip@0.6.0",
  "moonbitstack/moonrand@0.2.3",
  "moonbitstack/moongraph@0.3.6",
  "moonbitstack/moondask@0.1.6",
}
