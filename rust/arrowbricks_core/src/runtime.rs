//! Where the tasks that must outlive the caller's future run (cancel and close
//! requests, heartbeat ticks, event delivery).
//!
//! With the `python` feature this is `pyo3-async-runtimes`' global runtime, so
//! spawned tasks share it with `future_into_py` and Python task-locals keep
//! propagating. Without it the crate owns a small multi-thread runtime, so
//! those tasks still run when the caller's runtime is current-thread or is
//! being dropped. Everything else (chunk download workers, blocking decodes)
//! uses plain `tokio::spawn` and runs on the caller's runtime, which therefore
//! has to be a tokio one.

use std::future::Future;

use tokio::task::JoinHandle;

#[cfg(feature = "python")]
fn runtime() -> &'static tokio::runtime::Runtime {
    pyo3_async_runtimes::tokio::get_runtime()
}

#[cfg(not(feature = "python"))]
fn runtime() -> &'static tokio::runtime::Runtime {
    use std::sync::OnceLock;
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("arrowbricks")
            .build()
            .expect("failed to build the arrowbricks background runtime")
    })
}

pub(crate) fn spawn<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    runtime().spawn(fut)
}
