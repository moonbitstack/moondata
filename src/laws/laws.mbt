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

///|
pub fn arrow_align64_bound(
  n : Int32,
) -> Int32 where {
  proof_require: n >= 0 && n <= 1_000_000_000,
  proof_ensure: aligned => aligned >= n && aligned - n < 64 && aligned % 64 == 0,
} {
  if n == 0 {
    0
  } else {
    let rem = n % 64
    if rem == 0 {
      n
    } else {
      n + (64 - rem)
    }
  }
}

///|
pub fn parquet_range_skip_sound(
  page_max : Int32,
  threshold : Int32,
) -> Bool where {
  proof_ensure: skip => !skip || page_max <= threshold,
} {
  page_max <= threshold
}

///|
pub fn purged_embargo_disjoint(
  val_end : Int32,
  purge_gap : Int32,
  embargo : Int32,
) -> Int32 where {
  proof_require: val_end >= 0 &&
  purge_gap >= 0 &&
  embargo >= 0 &&
  val_end <= 1_000_000 &&
  purge_gap <= 1_000_000 &&
  embargo <= 1_000_000,
  proof_ensure: next_train => {
    next_train >= val_end && next_train == val_end + purge_gap + embargo
  },
} {
  val_end + purge_gap + embargo
}

///|
pub fn ephemeral_retention_zero(
  active : Int32,
) -> Int32 where {
  proof_require: active >= 0,
  proof_ensure: after => after == 0,
} {
  let _ = active
  0
}

///|
pub fn pipe_budget_safe(
  used : Int32,
  req : Int32,
  cap : Int32,
) -> Bool where {
  proof_require: used >= 0 &&
  req >= 0 &&
  cap >= 0 &&
  used <= 1_000_000_000 &&
  req <= 1_000_000_000,
  proof_ensure: ok => !ok || used + req <= cap,
} {
  used + req <= cap
}

///|
pub fn reservoir_cap_bound(
  stream_len : Int32,
  k : Int32,
) -> Int32 where {
  proof_require: stream_len >= 0 && k >= 0,
  proof_ensure: kept => kept >= 0 && kept <= k && kept <= stream_len,
} {
  if stream_len < k {
    stream_len
  } else {
    k
  }
}

///|
pub fn knob_clamp_idempotent(
  v : Int32,
  lo : Int32,
  hi : Int32,
) -> Int32 where {
  proof_require: lo <= hi,
  proof_ensure: r => r >= lo && r <= hi,
} {
  if v < lo {
    lo
  } else if v > hi {
    hi
  } else {
    v
  }
}
