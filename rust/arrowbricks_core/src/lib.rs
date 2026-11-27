//! Rust core of [arrowbricks](https://github.com/bmsuisse/arrowbricks): run SQL
//! on a Databricks SQL warehouse and get the result back as Arrow.
//!
//! It speaks Databricks' Thrift endpoint (the default) or the REST Statement
//! Execution API, fetches result chunks concurrently, restores their order and
//! decodes them to [`arrow_array::RecordBatch`]es, or encodes them as NDJSON.
//! The same code is the engine of the `arrowbricks` Python package, which
//! builds it with the `python` feature; as a Rust dependency you get none of
//! the Python machinery.
//!
//! ```no_run
//! use std::sync::Arc;
//! use arrowbricks_core::client::DbClient;
//! use arrowbricks_core::pipeline;
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let client = Arc::new(DbClient::new("adb-123.azuredatabricks.net", "warehouse-id", "token"));
//! let mut result = pipeline::execute(client, "SELECT 1 AS one", None, None, None, false).await?;
//! let (batches, _schema) = result.fetchall_arrow().await?;
//! println!("{} batch(es)", batches.len());
//! # Ok(()) }
//! ```
//!
//! # Modules
//!
//! - [`client`]: [`DbClient`](client::DbClient) and its configuration, auth
//!   ([`TokenProvider`](client::TokenProvider)), errors, query statistics and
//!   volume file transfer.
//! - [`pipeline`]: [`execute`](pipeline::execute) and the result streams.
//! - [`agent`]: bounded, text-rendered result previews.
//! - [`heartbeat`], [`json_convert`], [`thrift`]: building blocks used by the
//!   modules above. Public so the integration tests can reach them, but they
//!   are not covered by semver; prefer the modules above.
//!
//! # Runtime
//!
//! Call it from inside a tokio runtime (any flavor): the HTTP client, the chunk
//! download workers and the blocking decode tasks all need one, and they run on
//! the runtime you are in. Only tasks that must outlive the caller's future,
//! such as cancel and close requests, are spawned onto a small runtime this
//! crate owns.
//!
//! # Features
//!
//! None are enabled by default.
//!
//! - `python`: PyO3 bindings, built into the `arrowbricks._core` module.
//! - `extension-module`: `python` plus PyO3's `extension-module`, for the
//!   wheel built by maturin.
//! - `large-block-alloc`: installs a `#[global_allocator]` that returns large
//!   buffers to the OS immediately (Linux/glibc only). Meant for the Python
//!   extension, where it only sees this extension's allocations; do not enable
//!   it in a program that sets its own global allocator.

pub mod agent;
#[cfg(all(target_os = "linux", target_env = "gnu", feature = "large-block-alloc"))]
mod alloc;
#[cfg(feature = "python")]
mod arrow_ffi;
pub mod client;
pub mod heartbeat;
pub mod json_convert;
pub mod pipeline;
#[cfg(feature = "python")]
mod python;
mod runtime;
pub mod thrift;

#[cfg(all(target_os = "linux", target_env = "gnu", feature = "large-block-alloc"))]
#[global_allocator]
static GLOBAL: alloc::LargeBlockAlloc = alloc::LargeBlockAlloc;
