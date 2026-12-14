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
