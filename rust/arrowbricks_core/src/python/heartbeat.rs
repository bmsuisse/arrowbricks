//! The `HEARTBEAT` sentinel the streaming iterators yield.

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;

/// Marker type for the `HEARTBEAT` sentinel -- matches Python's own
/// `_streaming.py` (`class _Heartbeat: ...; HEARTBEAT = _Heartbeat()`): one
/// singleton instance, so a caller's `item is HEARTBEAT` identity check
/// works. `PyOnceLock` lazily creates that single instance on first use and
/// hands out clones of the *same* underlying object thereafter.
#[pyclass(name = "_Heartbeat")]
pub(super) struct PyHeartbeat;

#[pymethods]
impl PyHeartbeat {
    fn __repr__(&self) -> &'static str {
        "HEARTBEAT"
    }
}

static HEARTBEAT_SINGLETON: PyOnceLock<Py<PyHeartbeat>> = PyOnceLock::new();

pub(super) fn heartbeat_singleton(py: Python<'_>) -> PyResult<Py<PyHeartbeat>> {
    let cell: &Py<PyHeartbeat> = HEARTBEAT_SINGLETON.get_or_try_init(py, || Py::new(py, PyHeartbeat))?;
    Ok(cell.clone_ref(py))
}
