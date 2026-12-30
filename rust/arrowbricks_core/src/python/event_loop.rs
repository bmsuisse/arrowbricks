//! Which asyncio event loop a call belongs to, and carrying it into the tasks spawned for that call.

use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;

use crate::client;

/// Captures the running asyncio event loop (and `contextvars`) of the Python
/// code calling a public method, as `TaskLocals` plus the same value wrapped
/// as this call's `client::CallContext`. Called synchronously by every
/// public async method (directly, or via `future_into_py_in_call`) while the
/// caller's coroutine is running, so a loop is always there to find. Fails
/// (like `pyo3_async_runtimes::tokio::future_into_py` itself) when called
/// with no running loop.
pub(super) fn capture_call(py: Python<'_>) -> PyResult<(TaskLocals, client::CallContext)> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    let ctx: client::CallContext = Arc::new(locals.clone());
    Ok((locals, ctx))
}

/// `pyo3_async_runtimes::tokio::future_into_py`, plus: `fut` -- and every
/// task this crate spawns on its behalf, see `client::in_call_context` --
/// runs with the caller's event loop as its call context, captured here, at
/// the moment the Python awaitable is created. That is what lets an async
/// `token_provider` run on the right loop no matter which task asks for a
/// token (see `PyTokenProvider`). Every public async method goes through
/// this, not `future_into_py`.
pub(super) fn future_into_py_in_call<'py, F, T>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: std::future::Future<Output = PyResult<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    let (locals, ctx) = capture_call(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, client::with_call_context(Some(ctx), fut))
}

/// `true` if `locals`' event loop has been closed -- awaiting a coroutine on
/// it would fail with "Event loop is closed". A failed check counts as open.
fn loop_is_closed(py: Python<'_>, locals: &TaskLocals) -> bool {
    locals
        .event_loop(py)
        .call_method0(pyo3::intern!(py, "is_closed"))
        .and_then(|r| r.is_truthy())
        .unwrap_or(false)
}

/// Picks the asyncio event loop a Python callback's coroutine (an async
/// `token_provider` or `on_event`) runs on. In order:
///
/// 1. The loop of the call this request belongs to -- `client::CallContext`,
///    set by `future_into_py_in_call` when the Python awaitable was created
///    and carried into every task spawned for that call. This is the normal
///    case, from the outer task and from chunk workers, the Thrift fetch
///    loop or a heartbeat-wrapped submit alike.
/// 2. Whatever `pyo3_async_runtimes` finds from the current task or thread
///    (`get_current_locals`) -- e.g. `on_event` fired from a `Drop` on the
///    Python thread while its loop runs.
/// 3. The last loop found by 1 or 2 -- only for work that runs outside any
///    call, such as cleanup spawned from a `Drop` on a thread with no loop.
///
/// A loop that has been closed is skipped at 1 and 3 (a `Cursor` executed
/// in one `asyncio.run()` and fetched in the next).
///
/// Before 5.2.1, `PyTokenProvider` used only 2 and 3. On a cold client
/// whose first token request came from a spawned task -- every statement
/// `stream_query_json` submits, since its submit runs inside a
/// `HeartbeatWait` task -- there was nothing to find: "no running event
/// loop". And with one client used from several loops at once, 3 could
/// hand one loop's request to another loop.
pub(super) struct LoopResolver {
    last_known: Mutex<Option<TaskLocals>>,
}

impl LoopResolver {
    pub(super) fn new() -> Self {
        Self {
            last_known: Mutex::new(None),
        }
    }

    /// Must be called attached, from the task (or thread) making the
    /// request -- both 1 and 2 above read task-locals.
    pub(super) fn resolve(&self, py: Python<'_>) -> Option<TaskLocals> {
        let found = client::current_call_context()
            .and_then(|ctx| ctx.downcast_ref::<TaskLocals>().cloned())
            .filter(|locals| !loop_is_closed(py, locals))
            .or_else(|| pyo3_async_runtimes::tokio::get_current_locals(py).ok());
        // Locked only while attached and never across an `.await`, so the
        // lock order is always GIL -> this mutex.
        let mut last_known = self
            .last_known
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match found {
            Some(locals) => {
                *last_known = Some(locals.clone());
                Some(locals)
            }
            None => last_known.clone().filter(|locals| !loop_is_closed(py, locals)),
        }
    }
}
