//! `QueryStats` and the `on_event` callback that receives it.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;

use super::event_loop::LoopResolver;
use crate::client::{EventSink, QueryStatsData};

/// One query's timing/counters, handed to an `on_event` callback exactly
/// once, at completion -- see `README.md`'s own `on_event` section for the
/// user-facing description of each field, and `client::QueryStatsData` (the
/// plain, PyO3-agnostic struct this wraps) for how it's assembled.
/// `#[pyo3(get)]` fields on a real class, not a plain dict -- matching
/// `ResultSet`'s own shape above, the existing convention this crate uses
/// for structured return values crossing the Rust/Python boundary.
#[pyclass(name = "QueryStats")]
pub(super) struct PyQueryStats {
    #[pyo3(get)]
    statement_id: String,
    #[pyo3(get)]
    protocol: &'static str,
    #[pyo3(get)]
    warehouse_wait_s: f64,
    #[pyo3(get)]
    submit_to_ready_s: f64,
    #[pyo3(get)]
    fetch_s: f64,
    #[pyo3(get)]
    num_chunks: usize,
    #[pyo3(get)]
    bytes_downloaded: u64,
    #[pyo3(get)]
    retry_count: u32,
    #[pyo3(get)]
    concurrency_used: usize,
    #[pyo3(get)]
    outcome: &'static str,
}

impl From<QueryStatsData> for PyQueryStats {
    fn from(d: QueryStatsData) -> Self {
        Self {
            statement_id: d.statement_id,
            protocol: d.protocol,
            warehouse_wait_s: d.warehouse_wait_s,
            submit_to_ready_s: d.submit_to_ready_s,
            fetch_s: d.fetch_s,
            num_chunks: d.num_chunks,
            bytes_downloaded: d.bytes_downloaded,
            retry_count: d.retry_count,
            concurrency_used: d.concurrency_used,
            outcome: d.outcome,
        }
    }
}

#[pymethods]
impl PyQueryStats {
    fn __repr__(&self) -> String {
        format!(
            "QueryStats(statement_id={:?}, protocol={:?}, warehouse_wait_s={:.3}, submit_to_ready_s={:.3}, \
             fetch_s={:.3}, num_chunks={}, bytes_downloaded={}, retry_count={}, concurrency_used={}, outcome={:?})",
            self.statement_id,
            self.protocol,
            self.warehouse_wait_s,
            self.submit_to_ready_s,
            self.fetch_s,
            self.num_chunks,
            self.bytes_downloaded,
            self.retry_count,
            self.concurrency_used,
            self.outcome,
        )
    }
}

/// Bridges a Python `on_event` callable (sync or async, matching
/// `Callable[[QueryStats], None | Awaitable[None]]`) into Rust's
/// `client::EventSink` trait -- mirrors `PyTokenProvider`'s own sync/async
/// detection and picks the loop for an async callback the same way
/// (`LoopResolver`), with one deliberate difference driven by `EventSink`'s
/// own fire-and-forget contract: `on_event` here is a plain, *synchronous*
/// method. It resolves the loop in the *calling* task right now (cheap, no
/// `.await`), then spawns the actual dispatch (which may itself need to
/// await an async callback) onto the background runtime and returns
/// immediately -- a slow or raising `on_event` must never block or fail the
/// query that already has its result.
///
/// The `Drop`-triggered abandonment path (`total_timeout_s`/cancellation --
/// see `PoisonOnDrop`/`ReportOnDrop`'s own doc comments) runs in a task on
/// `pyo3_async_runtimes`'s background runtime. Since 5.2.1 that task carries
/// the call's context like every other spawned task, so the callback's loop
/// is found there too. Only a result dropped outside any call (garbage
/// collected on a thread with no running loop) falls back to the last loop
/// seen; a *sync* `on_event` never needs a loop at all and stays the most
/// reliable choice.
pub(super) struct PyEventSink {
    pub(super) callable: Py<PyAny>,
    pub(super) loops: LoopResolver,
}

impl PyEventSink {
    async fn dispatch(callable: Py<PyAny>, locals: Option<TaskLocals>, stats: QueryStatsData) {
        // Every failure mode here (bad callable, callback raises, callback
        // returns something unawaitable-but-truthy, etc.) is swallowed --
        // see this struct's own doc comment. No logging crate is a
        // dependency of this workspace (see Cargo.toml), so there's nowhere
        // to record this beyond a `debug_assertions`-only trace, not worth
        // adding a dependency for.
        let result: PyResult<()> = async {
            let (called, is_awaitable): (Py<PyAny>, bool) = Python::attach(|py| {
                let py_stats = Py::new(py, PyQueryStats::from(stats))?;
                let bound = callable.bind(py).call1((py_stats,))?;
                let is_awaitable = bound.hasattr("__await__")?;
                Ok::<_, PyErr>((bound.unbind(), is_awaitable))
            })?;
            if is_awaitable {
                let fut = Python::attach(|py| match &locals {
                    Some(l) => pyo3_async_runtimes::into_future_with_locals(l, called.bind(py).clone()),
                    None => {
                        // No loop to run it on (see this struct's doc
                        // comment); close it so Python doesn't warn that it
                        // was never awaited.
                        let _ = called.bind(py).call_method0(pyo3::intern!(py, "close"));
                        Err(PyRuntimeError::new_err("no running event loop for an async on_event"))
                    }
                })?;
                fut.await?;
            }
            Ok(())
        }
        .await;
        #[cfg(debug_assertions)]
        if let Err(e) = &result {
            eprintln!("arrowbricks: on_event callback raised, ignored (fire-and-forget): {e}");
        }
        let _ = result;
    }
}

impl EventSink for PyEventSink {
    fn on_event(&self, stats: QueryStatsData) {
        // Resolved here, synchronously, in the task (or on the thread) that
        // finished the query -- `dispatch` runs in a task of its own.
        let (callable, locals) = Python::attach(|py| (self.callable.clone_ref(py), self.loops.resolve(py)));
        // Fire-and-forget: intentionally not awaited, and not bound via
        // `let _ = ...` either (that specific pattern trips clippy's
        // `let_underscore_future`, which reasonably worries it's a
        // forgotten `.await` -- a bare statement makes the "detached on
        // purpose" intent unambiguous).
        pyo3_async_runtimes::tokio::get_runtime().spawn(Self::dispatch(callable, locals, stats));
    }
}
