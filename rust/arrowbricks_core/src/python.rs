//! The PyO3 layer: everything Python-specific, on top of the PyO3-free `client`/`pipeline`/`agent` modules.

mod client;
mod error;
mod event_loop;
mod heartbeat;
mod ipc;
mod ndjson;
mod query_stats;
mod result_set;
mod token_provider;

use pyo3::prelude::*;

use self::client::PyDbClient;
use self::error::{ArrowbricksError, AuthError, StatementError, TransientError};
use self::heartbeat::{PyHeartbeat, heartbeat_singleton};
use self::ndjson::PyNdjsonStreamIter;
use self::query_stats::PyQueryStats;
use self::result_set::{PyFetchallArrowStreamedIter, PyResultSet};
use crate::arrow_ffi::PyTable;

/// Registers as `arrowbricks._core` -- a compiled submodule bundled inside
/// the same `arrowbricks` wheel, not a separately published package. See
/// `[tool.maturin]` in the repo-root `pyproject.toml` (module-name =
/// "arrowbricks._core", manifest-path pointing back at this crate).
#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(client::_validate_timeout, m)?)?;
    m.add_function(wrap_pyfunction!(ipc::write_ipc_stream, m)?)?;
    m.add_function(wrap_pyfunction!(ipc::read_ipc_stream, m)?)?;
    m.add_class::<PyTable>()?;
    m.add_class::<PyDbClient>()?;
    m.add_class::<PyResultSet>()?;
    m.add_class::<PyHeartbeat>()?;
    m.add_class::<PyFetchallArrowStreamedIter>()?;
    m.add_class::<PyNdjsonStreamIter>()?;
    m.add_class::<PyQueryStats>()?;
    m.add("HEARTBEAT", heartbeat_singleton(m.py())?)?;
    m.add("ArrowbricksError", m.py().get_type::<ArrowbricksError>())?;
    m.add("TransientError", m.py().get_type::<TransientError>())?;
    m.add("AuthError", m.py().get_type::<AuthError>())?;
    m.add("StatementError", m.py().get_type::<StatementError>())?;
    Ok(())
}
