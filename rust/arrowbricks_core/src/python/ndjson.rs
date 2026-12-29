//! The async iterator behind `Client.stream_ndjson_lines`.

use std::sync::Arc;

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use tokio::sync::Mutex as AsyncMutex;

use super::error::api_error_to_pyerr;
use super::event_loop::future_into_py_in_call;
use super::heartbeat::heartbeat_singleton;
use crate::client::DbClient;
use crate::heartbeat::{HeartbeatStream, HeartbeatWait, Tick};
use crate::pipeline::{self, NdjsonStream};

/// State for `PyNdjsonStreamIter`. The iterator's first `__anext__` starts
/// the submit/poll/spawn-workers step (`Pending` -> `Submitting`), which is
/// heartbeated and timed like the chunk pulls in `Running`; one
/// `total_timeout_s` budget, counted from that first call, covers both.
pub(super) enum PyNdjsonStreamState {
    Pending {
        client: Arc<DbClient>,
        statement: String,
        catalog: Option<String>,
        schema: Option<String>,
        parameters: Option<serde_json::Value>,
        total_timeout_s: Option<f64>,
        non_finite_as_string: bool,
    },
    /// Submit/poll in flight under the same `total_timeout_s` budget (and
    /// heartbeats) as the chunk pulls that follow -- a timeout here drops
    /// the submit future, which cancels the statement server-side (see
    /// `pipeline/stats.rs`'s `CancelInFlightOnDrop`).
    Submitting {
        client: Arc<DbClient>,
        wait: HeartbeatWait<NdjsonStream>,
        total_timeout_s: Option<f64>,
    },
    Running {
        stream: Arc<AsyncMutex<NdjsonStream>>,
        heartbeat: HeartbeatStream<Vec<String>>,
    },
    Done,
}

/// Async iterator returned by `Client.stream_ndjson_lines`: yields the
/// `HEARTBEAT` singleton while waiting on the statement or any individual
/// chunk, and a `list[str]` of NDJSON lines per page of rows (in logical order),
/// until the result is exhausted.
#[pyclass(name = "NdjsonStreamIter")]
pub(super) struct PyNdjsonStreamIter {
    pub(super) state: Arc<AsyncMutex<PyNdjsonStreamState>>,
}

#[pymethods]
impl PyNdjsonStreamIter {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let state = self.state.clone();
        future_into_py_in_call(py, async move {
            let mut guard = state.lock().await;
            loop {
                match &mut *guard {
                    PyNdjsonStreamState::Done => return Err(PyStopAsyncIteration::new_err(())),
                    PyNdjsonStreamState::Pending { .. } => {
                        let PyNdjsonStreamState::Pending {
                            client,
                            statement,
                            catalog,
                            schema,
                            parameters,
                            total_timeout_s,
                            non_finite_as_string,
                        } = std::mem::replace(&mut *guard, PyNdjsonStreamState::Done)
                        else {
                            unreachable!()
                        };
                        let submit_client = client.clone();
                        let wait = HeartbeatWait::new(
                            async move {
                                pipeline::execute_ndjson_stream(
                                    submit_client,
                                    &statement,
                                    catalog.as_deref(),
                                    schema.as_deref(),
                                    parameters,
                                    non_finite_as_string,
                                )
                                .await
                            },
                            total_timeout_s,
                        );
                        *guard = PyNdjsonStreamState::Submitting {
                            client,
                            wait,
                            total_timeout_s,
                        };
                    }
                    PyNdjsonStreamState::Submitting { wait, .. } => {
                        let stream = match wait.tick().await {
                            Ok(Some(Tick::Heartbeat)) => {
                                return Python::attach(|py| heartbeat_singleton(py).map(|h| h.into_any()));
                            }
                            Ok(Some(Tick::Ready(stream))) => stream,
                            Ok(None) => unreachable!("Submitting is replaced as soon as its wait yields Ready"),
                            Err(e) => {
                                *guard = PyNdjsonStreamState::Done;
                                return Err(api_error_to_pyerr(e));
                            }
                        };
                        let PyNdjsonStreamState::Submitting {
                            client,
                            wait,
                            total_timeout_s,
                        } = std::mem::replace(&mut *guard, PyNdjsonStreamState::Done)
                        else {
                            unreachable!()
                        };
                        let heartbeat = HeartbeatStream::new(total_timeout_s)
                            .with_deadline(wait.deadline())
                            .with_cancel(pipeline::cancel_hook(
                                client,
                                stream.cancel_handle.clone(),
                                stream.stats.clone(),
                            ));
                        *guard = PyNdjsonStreamState::Running {
                            stream: Arc::new(AsyncMutex::new(stream)),
                            heartbeat,
                        };
                    }
                    PyNdjsonStreamState::Running { stream, heartbeat } => {
                        let stream_for_pull = stream.clone();
                        let tick_result = heartbeat
                            .tick(move || Box::pin(async move { stream_for_pull.lock().await.next_chunk().await }))
                            .await;
                        return match tick_result {
                            Ok(Some(Tick::Heartbeat)) => {
                                Python::attach(|py| heartbeat_singleton(py).map(|h| h.into_any()))
                            }
                            Ok(Some(Tick::Ready(lines))) => {
                                Python::attach(|py| Ok(lines.into_pyobject(py)?.into_any().unbind()))
                            }
                            Ok(None) => {
                                *guard = PyNdjsonStreamState::Done;
                                Err(PyStopAsyncIteration::new_err(()))
                            }
                            Err(e) => {
                                *guard = PyNdjsonStreamState::Done;
                                Err(api_error_to_pyerr(e))
                            }
                        };
                    }
                }
            }
        })
    }
}
