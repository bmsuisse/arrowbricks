pub mod agent;
#[cfg(all(target_os = "linux", target_env = "gnu", feature = "large-block-alloc"))]
mod alloc;
#[cfg(feature = "python-bindings")]
mod arrow_ffi;
pub mod client;
pub mod heartbeat;
pub mod json_convert;
pub mod pipeline;
#[cfg(feature = "python-bindings")]
mod python;
pub mod thrift;

#[cfg(all(target_os = "linux", target_env = "gnu", feature = "large-block-alloc"))]
#[global_allocator]
static GLOBAL: alloc::LargeBlockAlloc = alloc::LargeBlockAlloc;

fn spawn_background<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[cfg(feature = "python-bindings")]
    {
        pyo3_async_runtimes::tokio::get_runtime().spawn(future)
    }

    #[cfg(not(feature = "python-bindings"))]
    {
        tokio::spawn(future)
    }
}
