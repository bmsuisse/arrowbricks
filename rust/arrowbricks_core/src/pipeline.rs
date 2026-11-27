//! Reorder buffer (port of `_ResultSet._pull_one_chunk_table`) + Arrow-IPC
//! decode of the reordered chunk stream via arrow-rs, split into submodules
//! along this crate's own natural seams:
//!
//! - `reorder` -- `ReorderBuffer` + `decode_chunk`/`decode_chunk_item`, the
//!   primitives every backend and consumer in this module shares.
//! - `stats` -- observability/stats-accumulation plumbing (`cancel_hook`,
//!   `StatsReporter`, and the `PoisonOnDrop`/`ReportOnDrop` drop-guards that
//!   make sure a `QueryStats` event still fires on an abandoned fetch).
//! - `sea` -- the REST Statement-Execution-API backed `ResultStream`/
//!   `execute_lazy`/`run_pipeline`/`execute_lazy_prefer_inline`.
//! - `thrift_exec` -- the Thrift/TCLIService backed `execute_lazy_thrift` and
//!   everything it depends on (session handling, the sequential
//!   `FetchResults` discovery loop, concurrent link-download workers).
//! - `ndjson` -- the chunk-granularity `NdjsonStream`/`execute_ndjson_stream`
//!   path backing `stream_query_json`.
//!
//! See `rust/arrowbricks_core/README.md` for the crate-level design (reorder
//! buffer, heartbeat primitives, etc).

mod ndjson;
mod reorder;
mod sea;
mod stats;
#[cfg(test)]
mod test_support;
mod thrift_exec;

#[cfg(feature = "python")]
pub(crate) use reorder::decode_ipc_stream;

pub use ndjson::{NdjsonStream, execute_ndjson_stream};
pub(crate) use sea::execute_lazy_with_concurrency;
pub use sea::{ExecuteResult, ResultStream, execute_lazy, execute_lazy_prefer_inline, run_pipeline};
pub use stats::cancel_hook;
pub use thrift_exec::execute_lazy_thrift;
pub(crate) use thrift_exec::execute_lazy_thrift_with_concurrency;

/// Submits `statement` on the protocol `client` was configured with and
/// returns once result chunks are being fetched in the background, without
/// pulling any of them yet.
///
/// `prefer_inline` only matters for [`Protocol::Sea`](crate::client::Protocol::Sea):
/// it tries `disposition: INLINE` first (see [`execute_lazy_prefer_inline`]),
/// which can skip the chunk-fetch round trip for a small result at the cost of
/// a second execution when the result turns out too big. Thrift has no such
/// mode and ignores it.
pub async fn execute(
    client: std::sync::Arc<crate::client::DbClient>,
    statement: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
    parameters: Option<serde_json::Value>,
    prefer_inline: bool,
) -> Result<ResultStream, crate::client::ApiError> {
    if client.protocol == crate::client::Protocol::Thrift {
        execute_lazy_thrift(client, statement, catalog, schema, parameters).await
    } else if prefer_inline {
        execute_lazy_prefer_inline(client, statement, catalog, schema, parameters).await
    } else {
        execute_lazy(client, statement, catalog, schema, parameters).await
    }
}
