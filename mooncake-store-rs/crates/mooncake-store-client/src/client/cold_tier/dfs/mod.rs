//! Distributed storage (DFS) Cold Tier providers.
//!
//! A DFS provider owns its own physical metadata. It decides layout, placement, and
//! replication, so Mooncake runs no owner election, allocation, GC, or recovery for it and
//! only calls the operations the provider advertises.
//!
//! The provider-facing capability traits stay in cold_tier::nof under their Nof names.
//! Mooncake-managed NoF allocation and recovery stay there too. This module holds the
//! providers that implement those traits.

pub(crate) mod hf3fs_kvcache;
