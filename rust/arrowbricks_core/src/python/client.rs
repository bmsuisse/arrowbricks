//! `Client`: argument validation and the entry points that start a query or a volume-file operation.

use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::sync::Mutex as AsyncMutex;

use super::error::api_error_to_pyerr;
use super::event_loop::{LoopResolver, future_into_py_in_call};
use super::ndjson::{PyNdjsonStreamIter, PyNdjsonStreamState};
use super::query_stats::PyEventSink;
use super::result_set::{PyResultSet, column_pairs};
use super::token_provider::PyTokenProvider;
use crate::agent;
use crate::client::{self, DbClient, EventSink, Protocol, TokenProvider};
use crate::pipeline;

/// Reject invalid deadlines before spawning any work or consuming a result.
#[pyfunction]
pub(super) fn _validate_timeout(total_timeout_s: Option<f64>) -> PyResult<()> {
    if let Some(seconds) = total_timeout_s {
        let duration = std::time::Duration::try_from_secs_f64(seconds)
            .ok()
            .filter(|duration| std::time::Instant::now().checked_add(*duration).is_some());
        if duration.is_none() {
            return Err(PyValueError::new_err(
                "total_timeout_s must be a finite, non-negative, representable number of seconds",
            ));
        }
    }
    Ok(())
}

/// Turns the Python `data` argument of `upload_volume_file` into `Bytes`
/// without the per-element `Vec<u8>` extraction (20x slower) and, for the
/// common `bytes` case, without any copy.
fn upload_body(data: &Bound<'_, PyAny>) -> PyResult<bytes::Bytes> {
    if let Ok(b) = data.cast::<PyBytes>() {
        // Immutable, so the Python object can own the memory for the whole
        // upload (and every retry) with no copy.
        return Ok(bytes::Bytes::from_owner(pyo3::pybacked::PyBackedBytes::from(b.clone())));
    }
    // bytearray/memoryview/numpy/pyarrow are mutable or not owned by us: take
    // one contiguous copy now so later caller mutation cannot change the
    // upload mid-flight.
    let py = data.py();
    if let Ok(buffer) = pyo3::buffer::PyBuffer::<u8>::get(data) {
        return Ok(bytes::Bytes::from(buffer.to_vec(py)?));
    }
    // PyArrow buffers (and `array('b')`) export the signed-byte format `b`,
    // which `PyBuffer<u8>` refuses; the raw bits are the same bytes.
    if let Ok(buffer) = pyo3::buffer::PyBuffer::<i8>::get(data) {
        let signed = buffer.to_vec(py)?;
        return Ok(bytes::Bytes::from(
            signed.into_iter().map(|b| b as u8).collect::<Vec<u8>>(),
        ));
    }
    // Last resort keeps the pre-6.3 behaviour: any sequence of ints in 0..=255
    // (a `list[int]`, a numpy int64 array, ...). Slow, but it used to work.
    data.extract::<Vec<u8>>().map(bytes::Bytes::from).map_err(|_| {
        pyo3::exceptions::PyTypeError::new_err(
            "upload_volume_file data must be bytes, a byte buffer (bytearray, memoryview, numpy, pyarrow, ...) \
             or a sequence of ints in 0..=255",
        )
    })
}

/// Converts `parameters` (Databricks' own named-parameter format --
/// `[{"name": ..., "value": ..., "type": ...}]`, matching Python's own
/// `list[dict[str, Any]] | None`) from a raw Python object into
/// `serde_json::Value`, passed straight through to the request body -- this
/// crate does no validation of its own shape either, same as the Python
/// original.
fn parameters_to_value(py: Python<'_>, parameters: Option<Py<PyAny>>) -> PyResult<Option<serde_json::Value>> {
    parameters
        .map(|p| pythonize::depythonize::<serde_json::Value>(p.bind(py)))
        .transpose()
        .map_err(|e| PyValueError::new_err(format!("bad `parameters`: {e}")))
}

/// One Databricks SQL warehouse endpoint -- a persistent `reqwest::Client`
/// (connection pool) reused across every `execute` call, since repeated
/// TCP+TLS handshakes against the same host are pure waste.
#[pyclass(name = "Client")]
pub(super) struct PyDbClient {
    inner: Arc<DbClient>,
}

#[pymethods]
impl PyDbClient {
    /// Auth is either `token` (a static string) or `token_provider` (a
    /// callable, sync or async, returning a token string -- called on every
    /// request, no caching here), matching `DatabricksClient`'s own
    /// `__init__` validation.
    #[new]
    #[pyo3(signature = (
        host,
        warehouse_id,
        token=None,
        token_provider=None,
        chunk_fetch_concurrency=64,
        http_timeout=60.0,
        wait_timeout="30s".to_string(),
        warehouse_start_timeout=300.0,
        warehouse_confirmed_running_ttl_s=30.0,
        compress_results=true,
        protocol="thrift".to_string(),
        on_event=None,
        // Same literal-defaults-in-four-places pattern as
        // `chunk_fetch_concurrency` above (see AGENTS.md's own entry on that
        // one's footgun, and `client.rs`'s `DbClient` doc comment on
        // `retry_attempts`/`retry_max_wait_s`) -- these two literals must
        // match `client.rs`'s `RETRY_ATTEMPTS`/`RETRY_MAX_WAIT_S` consts,
        // `client.py`'s kwarg defaults, and `_core.pyi`'s stub.
        retry_attempts=6,
        retry_max_wait_s=20.0,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        host: String,
        warehouse_id: String,
        token: Option<String>,
        token_provider: Option<Py<PyAny>>,
        chunk_fetch_concurrency: usize,
        http_timeout: f64,
        wait_timeout: String,
        warehouse_start_timeout: f64,
        warehouse_confirmed_running_ttl_s: f64,
        compress_results: bool,
        protocol: String,
        on_event: Option<Py<PyAny>>,
        // Signed, not `u32` -- found in code review: a `u32` parameter makes
        // PyO3's own argument conversion reject a negative Python int (e.g.
        // `retry_attempts=-1`) with `OverflowError` *before* this
        // constructor body -- and its own `ValueError` below -- ever runs,
        // contradicting the `ValueError`-for-bad-retry-config contract
        // documented in `client.py`/README.md/CHANGELOG.md. `i64` accepts
        // any value a caller could plausibly pass (including negative) and
        // lets the explicit check below turn it into the documented,
        // catchable `ValueError` instead.
        retry_attempts: i64,
        retry_max_wait_s: f64,
    ) -> PyResult<Self> {
        let protocol = Protocol::parse(&protocol).map_err(PyValueError::new_err)?;
        // `Duration::from_secs_f64` panics on negative/NaN/infinite input --
        // reached directly from this constructor via `with_http_timeout`/
        // `with_warehouse_start_timeout`/`with_warehouse_confirmed_running_ttl`
        // below, a Rust panic across the FFI boundary surfaces to a Python
        // caller as an opaque `PanicException` instead of the `ValueError`
        // a bad constructor argument should raise. Found via adversarial
        // testing of hostile constructor args (e.g. `http_timeout=-5.0`),
        // not a real workload -- validated here, once, rather than making
        // every `with_*` setter fallible for every caller including
        // internal Rust ones that only ever pass known-good constants.
        for (name, seconds) in [
            ("http_timeout", http_timeout),
            ("warehouse_start_timeout", warehouse_start_timeout),
            ("warehouse_confirmed_running_ttl_s", warehouse_confirmed_running_ttl_s),
            ("retry_max_wait_s", retry_max_wait_s),
        ] {
            // Representable too, not just finite: `Duration::from_secs_f64` and
            // `Instant::now() + d` both panic on values like 1e30.
            let representable = std::time::Duration::try_from_secs_f64(seconds)
                .ok()
                .filter(|d| std::time::Instant::now().checked_add(*d).is_some());
            if representable.is_none() {
                return Err(PyValueError::new_err(format!(
                    "{name} must be a finite, non-negative, representable number of seconds, got {seconds}"
                )));
            }
        }
        if chunk_fetch_concurrency > client::MAX_CHUNK_FETCH_CONCURRENCY {
            return Err(PyValueError::new_err(format!(
                "chunk_fetch_concurrency must be at most {}, got {chunk_fetch_concurrency}",
                client::MAX_CHUNK_FETCH_CONCURRENCY
            )));
        }
        // `retry_attempts - 1` in `DbClient::retry_call_tracked`'s loop would
        // underflow at 0 -- and 0 (or negative) attempts would mean "never
        // even try the request," not a sensible retry policy either way.
        // `< 1`, not `== 0`, since `retry_attempts` is signed (see its own
        // doc comment above) and must reject negative values too.
        if retry_attempts < 1 {
            return Err(PyValueError::new_err(format!(
                "retry_attempts must be at least 1, got {retry_attempts}"
            )));
        }
        // `try_from` (not a bare `as u32` cast) -- `retry_attempts` is proven
        // `>= 1` above, but not yet bounded above; a bare `as` cast would
        // silently wrap a pathological value like `u32::MAX as i64 + 1` into
        // some small, unrelated `u32` instead of erroring, the same "wrong
        // exception type" class of surprise this whole fix exists to close.
        let retry_attempts = u32::try_from(retry_attempts)
            .map_err(|_| PyValueError::new_err(format!("retry_attempts is too large: {retry_attempts}")))?;
        let db_client = match (token, token_provider) {
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err(
                    "Client needs exactly one of `token` or `token_provider`, not both",
                ));
            }
            (Some(t), None) => DbClient::new(&host, &warehouse_id, &t),
            (None, Some(callable)) => {
                let provider: Arc<dyn TokenProvider> = Arc::new(PyTokenProvider {
                    callable,
                    loops: Arc::new(LoopResolver::new()),
                });
                DbClient::with_token_provider(&host, &warehouse_id, provider)
            }
            (None, None) => return Err(PyValueError::new_err("Client needs either `token` or `token_provider`")),
        };
        let mut db_client = db_client
            .with_concurrency(chunk_fetch_concurrency)
            .with_http_timeout(http_timeout)
            .with_wait_timeout(wait_timeout)
            .with_warehouse_start_timeout(warehouse_start_timeout)
            .with_warehouse_confirmed_running_ttl(warehouse_confirmed_running_ttl_s)
            .with_compress_results(compress_results)
            .with_protocol(protocol)
            .with_retry_attempts(retry_attempts)
            .with_retry_max_wait_s(retry_max_wait_s);
        if let Some(callable) = on_event {
            let sink: Arc<dyn EventSink> = Arc::new(PyEventSink {
                callable,
                loops: LoopResolver::new(),
            });
            db_client = db_client.with_on_event(sink);
        }
        Ok(Self {
            inner: Arc::new(db_client),
        })
    }

    /// Submits the statement and starts background chunk fetching, without
    /// pulling any of it yet -- returns a `ResultSet` for on-demand
    /// `fetchmany_arrow`/`fetchall_arrow`, mirroring `cursor.py`'s
    /// `execute()` + `_ResultSet` split (chunks fetched lazily as the
    /// caller actually needs them, not all upfront).
    ///
    /// `prefer_inline=True` tries `disposition: INLINE` first (see
    /// `pipeline::execute_lazy_prefer_inline`'s own doc comment) -- for a
    /// result the caller expects to be small, this can skip the chunk-fetch
    /// round trip entirely, at the cost of a second full statement execution
    /// if that expectation turns out wrong (too big, or an unsupported
    /// column type). Default `False`: unconditionally pays for two
    /// executions in that fallback case, which isn't worth it for a caller
    /// with no reason to expect a small result. Ignored (a silent no-op, not
    /// an error) when this client was constructed with `protocol="thrift"`
    /// -- Thrift has no INLINE-disposition equivalent, and its own
    /// `getDirectResults` mechanism already gets small-query latency
    /// without it (see `client::Protocol::Thrift`'s own doc comment).
    #[pyo3(signature = (statement, catalog=None, schema=None, parameters=None, prefer_inline=false))]
    fn execute<'py>(
        &self,
        py: Python<'py>,
        statement: String,
        catalog: Option<String>,
        schema: Option<String>,
        parameters: Option<Py<PyAny>>,
        prefer_inline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let client_for_result = client.clone();
        let parameters = parameters_to_value(py, parameters)?;
        future_into_py_in_call(py, async move {
            let stream = if client.protocol == Protocol::Thrift {
                pipeline::execute_lazy_thrift(client, &statement, catalog.as_deref(), schema.as_deref(), parameters)
                    .await
            } else if prefer_inline {
                pipeline::execute_lazy_prefer_inline(
                    client,
                    &statement,
                    catalog.as_deref(),
                    schema.as_deref(),
                    parameters,
                )
                .await
            } else {
                pipeline::execute_lazy(client, &statement, catalog.as_deref(), schema.as_deref(), parameters).await
            }
            .map_err(api_error_to_pyerr)?;
            Ok(PyResultSet {
                statement_id: stream.statement_id.clone(),
                num_chunks: stream.num_chunks,
                columns: column_pairs(&stream.columns),
                cancel_handle: stream.cancel_handle.clone(),
                stats: stream.stats.clone(),
                client: client_for_result,
                inner: Arc::new(AsyncMutex::new(stream)),
            })
        })
    }

    /// Returns a bounded typed preview (TSV or Markdown), or actionable JSON for a query failure.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (statement, *, max_rows=1000, max_bytes=10000, max_cell_chars=500, total_timeout_s=60.0, output_format="tsv", catalog=None, schema=None, parameters=None))]
    fn query_agent<'py>(
        &self,
        py: Python<'py>,
        statement: String,
        max_rows: usize,
        max_bytes: usize,
        max_cell_chars: usize,
        total_timeout_s: f64,
        output_format: &str,
        catalog: Option<String>,
        schema: Option<String>,
        parameters: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let format = agent::OutputFormat::parse(output_format).map_err(PyValueError::new_err)?;
        let options = agent::AgentOptions {
            max_rows,
            max_bytes,
            max_cell_chars,
            total_timeout_s,
            format,
        };
        options.validate().map_err(PyValueError::new_err)?;
        let client = self.inner.clone();
        let parameters = parameters_to_value(py, parameters)?;
        future_into_py_in_call(py, async move {
            Ok(agent::query(
                client,
                &statement,
                catalog.as_deref(),
                schema.as_deref(),
                parameters,
                options,
            )
            .await)
        })
    }

    /// Uploads `data` to a Unity Catalog volume path via the Files API,
    /// overwriting anything already there. `bytes` is borrowed zero-copy;
    /// `bytearray` and other contiguous byte buffers (memoryview, numpy
    /// `uint8`, pyarrow `Buffer`) are copied once, off the per-element path.
    #[pyo3(signature = (volume_path, data))]
    fn upload_volume_file<'py>(
        &self,
        py: Python<'py>,
        volume_path: String,
        data: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let data = upload_body(data)?;
        future_into_py_in_call(py, async move {
            client
                .upload_volume_file(&volume_path, data)
                .await
                .map_err(api_error_to_pyerr)
        })
    }

    /// Downloads the file at `volume_path` and returns its contents as `bytes`.
    fn download_volume_file<'py>(&self, py: Python<'py>, volume_path: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        future_into_py_in_call(py, async move {
            let data = client
                .download_volume_file(&volume_path)
                .await
                .map_err(api_error_to_pyerr)?;
            Ok(Python::attach(|py| pyo3::types::PyBytes::new(py, &data).unbind()))
        })
    }

    /// Deletes a file at `volume_path` (see `upload_volume_file`). A 404 is
    /// treated as success -- the file is already gone, fine for idempotent
    /// staging cleanup.
    fn delete_volume_file<'py>(&self, py: Python<'py>, volume_path: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        future_into_py_in_call(py, async move {
            client
                .delete_volume_file(&volume_path)
                .await
                .map_err(api_error_to_pyerr)
        })
    }

    /// Best-effort close of every currently-idle pooled session -- both the
    /// SEA pool (`DbClient::close_all_sessions`) and the Thrift pool
    /// (`DbClient::close_all_thrift_sessions`); whichever one this client's
    /// `protocol` never used is simply empty and closes nothing. Meant to be
    /// called from `DatabricksClient.aclose()`. Never raises: a session that
    /// fails to close is simply left for Databricks' own server-side TTL to
    /// reap.
    fn close_sessions<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        future_into_py_in_call(py, async move {
            client.close_all_sessions().await;
            client.close_all_thrift_sessions().await;
            Ok(())
        })
    }

    /// Paged counterpart to `execute`+`fetchall_arrow`, entirely
    /// backing `stream_query_json`: yields `HEARTBEAT` while waiting on each
    /// still-in-flight chunk (not just the initial statement wait), then a
    /// `list[str]` of NDJSON lines (one per row, arro3-`write_ndjson(
    /// explicit_nulls=True)`-compatible), at most 4096 rows per page, in logical
    /// order -- decode and JSON-encoding both happen here, so there's no
    /// further Python-side conversion step. Not async itself, same as
    /// `ResultSet.fetchall_arrow_streamed` -- the returned iterator's
    /// `__anext__` does the real work, including the initial submit/poll on
    /// its very first call.
    #[pyo3(signature = (statement, catalog=None, schema=None, parameters=None, total_timeout_s=None, non_finite_as_string=false))]
    #[allow(clippy::too_many_arguments)]
    fn stream_ndjson_lines(
        &self,
        py: Python<'_>,
        statement: String,
        catalog: Option<String>,
        schema: Option<String>,
        parameters: Option<Py<PyAny>>,
        total_timeout_s: Option<f64>,
        non_finite_as_string: bool,
    ) -> PyResult<PyNdjsonStreamIter> {
        _validate_timeout(total_timeout_s)?;
        let parameters = parameters_to_value(py, parameters)?;
        Ok(PyNdjsonStreamIter {
            state: Arc::new(AsyncMutex::new(PyNdjsonStreamState::Pending {
                client: self.inner.clone(),
                statement,
                catalog,
                schema,
                parameters,
                total_timeout_s,
                non_finite_as_string,
            })),
        })
    }
}
