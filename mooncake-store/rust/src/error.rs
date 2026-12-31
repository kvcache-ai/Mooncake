// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::ffi::NulError;

/// Errors returned by Mooncake Store operations.
///
/// `#[non_exhaustive]` so adding variants (e.g. backend-specific ones) is not a
/// breaking change; downstream matches must include a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// The native library returned a malformed or incompatible MasterClient response.
    #[error("invalid MasterClient response for {0}")]
    InvalidRpcResponse(&'static str),

    /// A required pointer argument was null (e.g. the store handle has not
    /// been initialised yet, or an internal allocation failed).
    #[error("null handle or pointer")]
    NullHandle,

    /// A C string could not be constructed because the input contains an
    /// interior null byte.
    #[error("string argument contains null byte: {0}")]
    InvalidString(#[from] NulError),

    /// The C layer returned a negative status code.
    #[error("store operation failed with code {0}")]
    OperationFailed(i32),

    /// The requested key does not exist in the store.
    ///
    /// This variant is available for consumers that perform an explicit
    /// existence check (e.g. via [`crate::MooncakeStore::is_exist`]) before
    /// acting on the result. The C API itself does not expose a distinct
    /// "not found" error code, so internal methods return
    /// [`OperationFailed`](StoreError::OperationFailed) instead.
    #[error("key not found")]
    NotFound,

    /// One or more arguments are invalid (e.g. mismatched array lengths).
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// The Mooncake shared library could not be loaded, or it does not export
    /// the expected `store_c.h` C ABI (a required symbol was missing).
    ///
    /// Only ever produced by the `dlopen` backend (see `load_library`), but
    /// always present so `StoreError` is identical across backends.
    #[error("failed to load Mooncake shared library: {0}")]
    LibraryLoad(String),

    /// `load_library` was called after the library had already been loaded; it
    /// must be called before creating any store.
    ///
    /// Only ever produced by the `dlopen` backend.
    #[error("Mooncake shared library already loaded; call load_library() before creating a store")]
    LibraryAlreadyLoaded,
}
