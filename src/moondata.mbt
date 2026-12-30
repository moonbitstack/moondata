///|
/// Core columnar types, declarative `DataSchema` checks, and unified `Refused` errors.
pub using @col {
  trait ColumnCheck,
  type ColumnRule,
  type DataFrame,
  type DataSchema,
  type DType,
  type Field,
  type InSetCheck,
  type MonotonicCheck,
  type NotNullCheck,
  type NullRatioCheck,
  type RangeCheck,
  type Refused,
  type Scalar,
  type Schema,
  type Series,
  type UniqueCheck,
  type ValidationIssue,
  type ValidationReport,
}

///|
/// Lazy relational expressions, query planner, and window-frame specifications.
pub using @expr {
  type AggOp,
  type AsofStrategy,
  type ClosedSide,
  type DtOp,
  type DtUnit,
  type Expr,
  type JoinHow,
  type LazyFrame,
  type LogicalPlan,
  type SortKey,
  type StrOp,
  type WindowBound,
  type WindowFrame,
  col,
  lit_bool,
  lit_f64,
  lit_i64,
  lit_null,
  lit_str,
  when,
}

///|
/// Vectorized execution engine, pluggable block executors, and temporal window ops.
pub using @exec {
  trait BlockExecutor,
  type DaskExecutor,
  type SequentialExecutor,
  collect,
  collect_chunked,
  collect_dask,
  collect_plan,
  eval_window_frame,
  ewm_mean,
  group_by_dynamic,
}

///|
/// Columnar and streaming I/O for Apache Arrow IPC, Feather, Parquet v2, CSV, and JSON/NDJSON.
pub using @io {
  trait ByteSink,
  type ArrowOptions,
  type BufferSink,
  type CsvOptions,
  type JsonOptions,
  type ParquetColumnStats,
  type ParquetCompression,
  type ParquetMeta,
  type ParquetOptions,
  type ParquetPageIndex,
  type ParquetPredicate,
  type ParquetRowGroupMeta,
  type StreamFrame,
  align64,
  default_arrow_options,
  default_json_options,
  default_parquet_options,
  read_arrow_stream,
  read_csv,
  read_feather,
  read_ipc,
  read_json,
  read_ndjson,
  read_parquet,
  read_parquet_meta,
  scan_csv,
  scan_ndjson,
  scan_parquet,
  sink_ipc,
  sink_ndjson,
  sink_parquet,
  write_arrow_stream,
  write_csv,
  write_feather,
  write_ipc,
  write_json,
  write_ndjson,
  write_parquet,
}

///|
/// Unified dataset carriers and four-state memory lifecycle (`Eager`/`Lazy`/`Ephemeral`/`Cow`).
pub using @dataset {
  type ArrayDataset,
  type CaseDataset,
  type ColumnRoles,
  type CowDataset,
  type CowFrame,
  type Dataset,
  type DatasetMode,
  type EvalCase,
  type IterDataset,
  type LoadPolicy,
  type PreferencePair,
  type RelationEdge,
  type RelationalDataset,
  type ShardEntry,
  type ShardedDataset,
  type StorageDataset,
  type SubsetDataset,
  type TabularDataset,
  type TrajectoryDataset,
  type Transition,
}

///|
/// Leak-proof cross-validation and temporal splitting strategies.
pub using @split {
  type FoldSplit,
  group_k_fold,
  k_fold,
  leave_one_out,
  purged_k_fold,
  repeated_stratified_k_fold,
  sliding_window_split,
  stratified_group_k_fold,
  stratified_k_fold,
  time_series_split,
  train_val_test_split,
}

///|
/// Deterministic samplers, batch samplers, and streaming reservoir sampling algorithms.
pub using @sample {
  trait BatchSampler,
  trait Sampler,
  type BucketByLengthSampler,
  type DistributedSampler,
  type EpisodicSampler,
  type EpisodicTask,
  type RandomSampler,
  type SequentialSampler,
  type StratifiedBatchSampler,
  type StratifiedReservoir,
  type WeightedRandomSampler,
  reservoir_sample,
  weighted_reservoir_sample,
}

///|
/// Composable data pipelines, byte-budget backpressure, and stateful data loaders.
pub using @pipe {
  trait FrameTransform,
  type Collate,
  type DataLoader,
  type DataPipe,
  type LoaderConfig,
  type LoaderState,
  type PipeBudget,
  default_loader_config,
  identity_collate,
  sample_mux,
}
