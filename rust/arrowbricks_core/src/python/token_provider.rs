//! Python `token_provider` callables as a `client::TokenProvider`.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;

use super::event_loop::LoopResolver;
use crate::client::{ApiError, ApiErrorKind, TokenFuture, TokenProvider};

/// Wraps a `PyErr` raised by the caller's own `token_provider` callable (its
/// call itself, awaiting its coroutine, or extracting a non-`str` return
/// value) into an `ApiError`. This function's *only* caller is
/// `PyTokenProvider::get_token` -- every `PyErr` reaching it happened while
/// this crate was specifically trying to obtain a bearer token, so `kind:
/// ApiErrorKind::Auth` is justified by that calling context alone, not by
/// inspecting the exception's own type (there's no reliable way to tell
/// "the token provider raised an auth-specific error" from "it raised some
/// other exception" from the exception object itself -- a caller's
/// `token_provider` can raise anything). Found in code review: this used to
/// be unconditionally `ApiErrorKind::Other`, so a `token_provider` that
/// itself fails with an auth error (e.g. a refreshed OAuth token comes back
/// unauthorized) never surfaced as `AuthError` -- exactly the case
/// README.md's `except AuthError: refresh_credentials()` pattern most wants
/// to catch. `transient: false` (unchanged): a `token_provider` failure is
/// not retried by `retry_call_tracked` the way a transient HTTP status is --
/// if the caller's own callable is broken, retrying immediately without
/// giving it a chance to fix itself isn't obviously safe either, so this
/// isn't the fix's concern.
fn py_err_to_api_error(e: PyErr) -> ApiError {
    ApiError {
        message: e.to_string(),
        transient: false,
        kind: ApiErrorKind::Auth,
    }
}

/// Bridges a Python `token_provider` callable (sync or async, matching
/// `TokenProvider = Callable[[], str | Awaitable[str]]`) into Rust's
/// `client::TokenProvider` trait. Calling it re-attaches to the GIL only for
/// the parts that actually touch Python -- the call itself, the awaitable
/// check, and extracting the final string -- not for the whole future,
/// since `future_into_py`'s machinery already detaches the GIL around
/// whatever this future awaits.
///
/// A sync provider is simply called, on whichever tokio thread asks. An
/// async provider's coroutine has to run on an asyncio event loop, and
/// `get_token` is not only called from the outer task of a public method:
/// chunk-fetch workers (`fetch_chunks_with_backpressure`), the Thrift fetch
/// loop, `HeartbeatWait`'s submit task (all of `stream_query_json`), and
/// best-effort cancels all run in tasks this crate spawns, where no loop is
/// current. `LoopResolver` (see its doc comment) finds the loop of the call
/// the request belongs to, captured when that call's Python awaitable was
/// created and carried into every spawned task by `client::CallContext`.
/// Because the loop belongs to the call, not to the client, one
/// `DatabricksClient` works from several loops in turn (separate
/// `asyncio.run()`s) or at once (one loop per thread), each request's
/// coroutine running on its own caller's loop with its caller's
/// `contextvars`. See `tests/test_token_provider_event_loop.py`.
pub(super) struct PyTokenProvider {
    pub(super) callable: Py<PyAny>,
    pub(super) loops: Arc<LoopResolver>,
}

impl TokenProvider for PyTokenProvider {
    fn get_token(&self) -> TokenFuture {
        let callable = Python::attach(|py| self.callable.clone_ref(py));
        let loops = self.loops.clone();

        Box::pin(async move {
            // One `attach` for the call, the awaitable check and (async
            // provider only) picking the loop: none of it crosses an
            // `.await`. `resolve` reads task-locals, so it has to run here,
            // in the task that asked for the token -- this future is polled
            // by that task.
            let (called, locals): (Py<PyAny>, Option<Option<TaskLocals>>) = Python::attach(|py| {
                let bound = callable.bind(py).call0()?;
                // Mirrors Python's own `inspect.isawaitable(result)` check
                // in `_bearer_token`: a plain sync callable's return value
                // has no `__await__`, an async callable's coroutine/Future
                // does.
                let locals = if bound.hasattr("__await__")? {
                    Some(loops.resolve(py))
                } else {
                    None
                };
                Ok::<_, PyErr>((bound.unbind(), locals))
            })
            .map_err(py_err_to_api_error)?;

            let result_obj: Py<PyAny> = match locals {
                None => called,
                Some(Some(locals)) => {
                    let fut = Python::attach(|py| {
                        pyo3_async_runtimes::into_future_with_locals(&locals, called.bind(py).clone())
                    })
                    .map_err(py_err_to_api_error)?;
                    fut.await.map_err(py_err_to_api_error)?
                }
                Some(None) => {
                    // Only reachable for a request outside any call, on a
                    // thread with no loop, before any loop was ever seen.
                    // Close the coroutine so Python doesn't warn that it was
                    // never awaited.
                    Python::attach(|py| {
                        let _ = called.bind(py).call_method0(pyo3::intern!(py, "close"));
                    });
                    return Err(ApiError {
                        message: "token_provider returned an awaitable, but no running asyncio event loop \
                                  is known to await it on"
                            .to_string(),
                        transient: false,
                        kind: ApiErrorKind::Auth,
                    });
                }
            };

            Python::attach(|py| result_obj.bind(py).extract::<String>()).map_err(py_err_to_api_error)
        })
    }
}
