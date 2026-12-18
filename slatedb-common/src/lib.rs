//! Common utilities shared across SlateDB crates.
//!
//! This crate contains utilities that are used by multiple SlateDB
//! crates. It is intended to be a lightweight dependency that can be
//! included in other crates without adding significant overhead.
//!
//! `slatedb-common` should not depend on any other SlateDB crates to avoid
//! circular dependencies. It can depend on third-party crates as needed.

#![cfg_attr(test, allow(clippy::unwrap_used))]
#![warn(clippy::panic)]
#![cfg_attr(test, allow(clippy::panic))]
#![allow(clippy::result_large_err, clippy::too_many_arguments)]
// Disallow non-approved non-deterministic types and functions in production code
#![deny(clippy::disallowed_types, clippy::disallowed_methods)]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_macros,
        clippy::disallowed_types,
        clippy::disallowed_methods
    )
)]

pub mod clock;
pub mod file_handle_cache;
pub mod metrics;
pub mod object_metadata;
pub mod rand;
pub mod retry;
pub mod single_flight;
pub mod utils;
pub mod vfs;
#[cfg(all(
    target_os = "linux",
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "powerpc64"
    ),
    feature = "io_uring"
))]
pub mod vfs_uring;

#[cfg(feature = "test-util")]
pub use clock::MockSystemClock;
pub use clock::{DefaultSystemClock, SystemClock, SystemClockTicker};
pub use object_metadata::{IdentifiedObjectMetadata, ObjectMetadata};
pub use rand::DbRand;
pub use utils::timeout;
