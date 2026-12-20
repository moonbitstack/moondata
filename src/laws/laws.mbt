// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
pub fn slice_end_bound(
  offset : Int32,
  len : Int32,
  total : Int32,
) -> Int32 where {
  proof_require: offset >= 0 && len >= 0 && total >= 0 && offset <= total,
  proof_ensure: result => result >= offset && result <= total,
} {
  if offset + len > total {
    total
  } else {
    offset + len
  }
}

///|
pub fn categorical_code_valid(
  code : Int32,
  dict_len : Int32,
) -> Bool where {
  proof_require: dict_len >= 0,
  proof_ensure: result => !result || (code >= 0 && code < dict_len),
} {
  code >= 0 && code < dict_len
}

///|
pub fn fixed_list_dim_guard(
  dim : Int32,
) -> Int32 where {
  proof_ensure: result => result >= 1 && result <= 4096,
} {
  if dim < 1 {
    1
  } else if dim > 4096 {
    4096
  } else {
    dim
  }
}

///|
pub fn ipc_budget_valid(
  size : Int32,
  limit : Int32,
) -> Bool where {
  proof_require: size >= 0 && limit >= 0,
  proof_ensure: result => !result || size <= limit,
} {
  size <= limit
}

///|
pub fn kfold_partition_conserved(
  n : Int32,
  val_len : Int32,
) -> Int32 where {
  proof_require: n >= 2 && val_len >= 0 && val_len <= n,
  proof_ensure: train_len => train_len >= 0 && train_len + val_len == n,
} {
  n - val_len
}

///|
pub fn timeseries_gap_no_leak(
  val_start : Int32,
  gap : Int32,
) -> Int32 where {
  proof_require: val_start >= 1 && gap >= 0 && val_start > gap,
  proof_ensure: train_end => train_end >= 1 && train_end + gap == val_start,
} {
  val_start - gap
}

///|
pub fn distributed_shard_bounds(
  n : Int32,
  replicas : Int32,
  rank : Int32,
) -> Bool where {
  proof_require: n >= 0 && replicas >= 1 && rank >= 0 && rank < replicas,
  proof_ensure: result => result,
} {
  rank >= 0 && rank < replicas && n >= 0
}

///|
pub fn lazy_cache_bounded(
  cached : Int32,
  limit : Int32,
) -> Int32 where {
  proof_require: cached >= 0 && limit >= 1,
  proof_ensure: kept => kept >= 0 && kept <= limit && kept <= cached,
} {
  if cached > limit {
    limit
  } else {
    cached
  }
}

///|
pub fn cow_index_in_bounds(
  idx : Int32,
  len : Int32,
) -> Bool where {
  proof_require: len >= 0,
  proof_ensure: result => !result || (idx >= 0 && idx < len),
} {
  idx >= 0 && idx < len
}
