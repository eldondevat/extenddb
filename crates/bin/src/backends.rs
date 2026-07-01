// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backend linking.
//!
//! Storage backends register themselves at load time via `inventory::submit!`
//! (bootstrapper, operations engine, config deserializer, server components,
//! and the settings/diagnostics store factories). Those registrations are
//! retained only if the backend crate is linked into the binary, and the linker
//! links a crate only when it is referenced. An enabled-but-unreferenced
//! optional dependency therefore has its registrations silently dead-stripped.
//!
//! [`link_all`] provides exactly one reference per enabled backend, so every
//! backend selected by a Cargo feature is linked and registered. This is the
//! single, explicit place that owns the backend-to-binary linking contract.
//!
//! To add a backend:
//! 1. add it as an optional dependency and a feature in `Cargo.toml`,
//! 2. implement the storage traits and `inventory::submit!` registrations and
//!    expose a `pub fn link()` in the backend crate,
//! 3. add a feature-gated `link()` call below.

// Developer mode relaxes the security posture (plain HTTP on loopback, open
// authorization). It is a dev/CI-only profile and must be built only with a
// dev/CI-suitable backend. Rather than denying each production backend by name
// (every backend is a production backend unless proven otherwise, so a deny-list
// would have to grow with each new one), require a known dev backend: dev-mode
// compiles only when `sqlite` is enabled. `sqlite-memory` enables `sqlite`, so it
// is covered too; postgres — or any future production backend — fails the build,
// so there is no path by which a production deployment can serve in dev mode.
#[cfg(all(feature = "dev-mode", not(feature = "sqlite")))]
compile_error!(
    "the `dev-mode` feature requires a dev/CI backend such as `sqlite`; it must \
     not be built with a production backend like `postgres` (build with \
     `--no-default-features --features sqlite-memory,dev-mode`)"
);

/// Reference every backend enabled at build time so its registrations link.
///
/// Call once, before any code that resolves a backend by name (which is all
/// commands, since even `version` enumerates registered backends).
pub fn link_all() {
    #[cfg(feature = "postgres")]
    extenddb_storage_postgres::link();
    #[cfg(feature = "sqlite")]
    extenddb_storage_sqlite::link();
}
