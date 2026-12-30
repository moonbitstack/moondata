name = "moonbitstack/moondata"

version = "0.4.0"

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
  "moonbitstack/moonvec@0.3.0",
  "moonbitstack/mooncsv@0.4.0",
  "moonbitstack/moondb@0.6.0",
  "moonbitstack/moonvar@0.6.0",
  "moonbitstack/moondate@0.6.0",
  "moonbitstack/moonjson@0.8.0",
  "moonbitstack/moonknob@0.5.0",
  "moonbitstack/moonmodel@0.5.0",
  "moonbitstack/moonzip@0.9.0",
  "moonbitstack/moonrand@0.5.0",
  "moonbitstack/moongraph@0.5.0",
  "moonbitstack/moondask@0.2.0",
  "moonbitstack/moonward@0.5.0",
  "moonbitstack/moonsync@0.4.0",
}
