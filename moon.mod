name = "moonbitstack/moondata"

version = "0.3.0"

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
  "moonbitstack/moonvec@0.2.3",
  "moonbitstack/mooncsv@0.1.1",
  "moonbitstack/moondb@0.4.5",
  "moonbitstack/moonvar@0.3.5",
  "moonbitstack/moondate@0.2.3",
  "moonbitstack/moonjson@0.5.4",
  "moonbitstack/moonknob@0.3.1",
  "moonbitstack/moonmodel@0.2.5",
  "moonbitstack/moonzip@0.5.2",
  "moonbitstack/moonrand@0.2.3",
  "moonbitstack/moongraph@0.3.4",
  "moonbitstack/moondask@0.1.3",
}
