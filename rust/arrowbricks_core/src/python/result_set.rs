//! `ResultSet` and its heartbeating `fetchall_arrow_streamed` iterator.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use tokio::sync::Mutex as AsyncMutex;

use super::client::_validate_timeout;
use super::error::api_error_to_pyerr;
use super::event_loop::{capture_call, future_into_py_in_call};
use super::heartbeat::heartbeat_singleton;
use crate::arrow_ffi::PyTable;
use crate::client::{self, CancelHandle, DbClient, QueryStatsAccumulator};
use crate::heartbeat::{HeartbeatWait, Tick};
use crate::pipeline::{self, ResultStream};

/// One statement's worth of lazily-fetched result. `fetchmany_arrow`/
/// `fetchall_arrow` pull and decode only as many chunks as needed to satisfy
/// the request, buffering the rest at the Arrow `RecordBatch` level.
#[pyclass(name = "ResultSet")]
pub(super) struct PyResultSet {
    #[pyo3(get)]
    pub(super) statement_id: String,
    #[pyo3(get)]
    pub(super) num_chunks: usize,
    /// (name, type_name) pairs from the manifest -- a pre-fetch estimate
    /// only (Databricks doesn't include every manifest's schema, and this
    /// crate doesn't correct/validate it against the real Arrow schema);
    /// used for `Cursor.description`-style compatibility.
    #[pyo3(get)]
    pub(super) columns: Vec<(String, Option<String>)>,
    /// Copied out at construction time (same reason `statement_id`/
    /// `num_chunks`/`columns` are, rather than reached through `inner`'s
    /// `AsyncMutex`): `fetchall_arrow_streamed` needs these to build its
    /// `HeartbeatWait::with_cancel` hook synchronously, without locking a
    /// mutex that's about to be locked again by that same call's own
    /// `fetchall_arrow()`.
    pub(super) cancel_handle: CancelHandle,
    pub(super) stats: Arc<QueryStatsAccumulator>,
    pub(super) client: Arc<DbClient>,
    pub(super) inner: Arc<AsyncMutex<ResultStream>>,
}

pub(super) fn column_pairs(columns: &[client::ColumnDescription]) -> Vec<(String, Option<String>)> {
    columns.iter().map(|c| (c.name.clone(), c.type_name.clone())).collect()
}

/// `schema` is `None` for a zero-batch result -- falls back to an empty
/// schema rather than a schema-less `Table`.
fn batches_to_pytable(batches: Vec<RecordBatch>, schema: Option<SchemaRef>) -> PyResult<PyTable> {
    let schema = schema.unwrap_or_else(|| Arc::new(Schema::empty()));
    PyTable::try_new(batches, schema)
}

#[pymethods]
impl PyResultSet {
    /// Returns a `Table` with up to `n` rows -- fewer if the result is
    /// exhausted first (matching `_ResultSet.fetchmany_arrow`'s contract).
    fn fetchmany_arrow<'py>(&self, py: Python<'py>, n: usize) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py_in_call(py, async move {
            let mut stream = inner.lock().await;
            let (batches, schema) = stream.fetchmany_arrow(n).await.map_err(api_error_to_pyerr)?;
            batches_to_pytable(batches, schema)
        })
    }

    /// Drains everything remaining into one `Table`.
    fn fetchall_arrow<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py_in_call(py, async move {
            let mut stream = inner.lock().await;
            let (batches, schema) = stream.fetchall_arrow().await.map_err(api_error_to_pyerr)?;
            batches_to_pytable(batches, schema)
        })
    }

    /// Like `fetchall_arrow()`, but yields `HEARTBEAT` while pulling chunks
    /// instead of blocking silently -- for a caller bridging e.g. an SSE
    /// connection through the full download, not just `execute_streamed`'s
    /// initial wait for the statement to become ready. Downloading many
    /// chunks for a large result can itself take a while.
    ///
    /// Not async itself, but the fetch starts right here, so the caller's
    /// event loop is captured here too (see `future_into_py_in_call`): the
    /// spawned fetch and its cancel hook both run in that call context.
    /// With no running loop the context is simply empty, as for a sync
    /// `token_provider` it never matters.
    #[pyo3(signature = (total_timeout_s=None))]
    fn fetchall_arrow_streamed(
        &self,
        py: Python<'_>,
        total_timeout_s: Option<f64>,
    ) -> PyResult<PyFetchallArrowStreamedIter> {
        _validate_timeout(total_timeout_s)?;
        let ctx = capture_call(py).ok().map(|(_, ctx)| ctx);
        client::enter_call_context(ctx, || {
            let inner = self.inner.clone();
            let fut = async move { inner.lock().await.fetchall_arrow().await };
            let wait = HeartbeatWait::new(fut, total_timeout_s).with_cancel(pipeline::cancel_hook(
                self.client.clone(),
                self.cancel_handle.clone(),
                self.stats.clone(),
            ));
            Ok(PyFetchallArrowStreamedIter {
                wait: Arc::new(AsyncMutex::new(Some(wait))),
            })
        })
    }

    /// The real Arrow schema, once known (after at least one chunk has been
    /// fetched and decoded) -- `(name, type_name)` pairs, matching
    /// `Cursor.description`'s shape. `None` before any fetch (the caller
    /// should fall back to `columns`, the manifest-based pre-fetch
    /// estimate). Computed directly from the decoded `arrow_schema::Schema`
    /// here, so no Arrow library is needed to read it.
    fn schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py_in_call(py, async move {
            let stream = inner.lock().await;
            Ok(stream.schema.as_ref().map(|s| {
                s.fields()
                    .iter()
                    .map(|f| (f.name().clone(), f.data_type().to_string()))
                    .collect::<Vec<_>>()
            }))
        })
    }
}

/// Async iterator returned by `ResultSet.fetchall_arrow_streamed`: yields
/// the `HEARTBEAT` singleton zero or more times, then a `Table` exactly
/// once, then stops.
#[pyclass(name = "FetchallArrowStreamedIter")]
pub(super) struct PyFetchallArrowStreamedIter {
    wait: Arc<AsyncMutex<Option<HeartbeatWait<FetchedBatches>>>>,
}

/// A fetched result: its record batches and (when the server sent one) the schema.
type FetchedBatches = (Vec<RecordBatch>, Option<SchemaRef>);

#[pymethods]
impl PyFetchallArrowStreamedIter {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let wait = self.wait.clone();
        future_into_py_in_call(py, async move {
            let mut guard = wait.lock().await;
            let Some(w) = guard.as_mut() else {
                return Err(PyStopAsyncIteration::new_err(()));
            };
            match w.tick().await {
                Ok(Some(Tick::Heartbeat)) => Python::attach(|py| heartbeat_singleton(py).map(|h| h.into_any())),
                Ok(Some(Tick::Ready((batches, schema)))) => {
                    *guard = None;
                    let table = batches_to_pytable(batches, schema)?;
                    Python::attach(|py| Py::new(py, table).map(|t| t.into_any()))
                }
                Ok(None) => Err(PyStopAsyncIteration::new_err(())),
                Err(e) => {
                    *guard = None;
                    Err(api_error_to_pyerr(e))
                }
            }
        })
    }
}
