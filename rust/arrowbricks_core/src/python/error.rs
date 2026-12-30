//! The exception types Python sees, and the one mapping onto them.

use pyo3::prelude::*;

use crate::client::{ApiError, ApiErrorKind};

// ---- Typed error taxonomy (2026-08-11 design doc) -------------------------
//
// Every `ApiError` crossing this FFI boundary used to collapse to a plain
// `PyRuntimeError::new_err(e.message)` at ~15 call sites below -- a caller
// couldn't programmatically distinguish "safe to retry" from "don't retry"
// from "auth problem" without regex-parsing `str(exc)`. `ApiError` already
// carried `transient: bool` (and, as of the same change that added this
// hierarchy, `kind: ApiErrorKind`) internally; this section wires both
// across the boundary as real, catchable Python exception *types* instead --
// see `api_error_to_pyerr` below, used at every one of those call sites.
//
// `create_exception!` (not a hand-rolled `#[pyclass]`) is the standard PyO3
// pattern for a new Python exception type -- it registers a real CPython
// exception class with the given base, so `isinstance`/`except` work exactly
// like any built-in exception, and (unlike defining these as plain Python
// classes in `_errors.py` and reaching for them via `py.import(...)` from
// Rust on every error) needs no per-error Python-level module lookup.
//
// Deliberately kept small and flat: a single `ArrowbricksError` base
// (subclassing `PyRuntimeError`, not `PyException` -- see its own doc
// comment for why backward compatibility matters here), then exactly three
// subclasses split by what actually changes a caller's response:
// `TransientError` (backoff and retry -- every internal retry in
// `retry_call_tracked` was already exhausted by the time this reaches
// Python), `AuthError` (401/403 survived every internal retry too, each of
// which re-fetched a token -- the credential itself is bad, not the
// request), and `StatementError` (the SQL statement failed/was canceled
// server-side -- retrying the identical statement fails identically, this
// is not a transport problem at all). Everything else (parse/decode/
// internal-invariant errors, and any permanent non-auth/non-statement HTTP
// status) stays the plain `ArrowbricksError` base.
//
// `QueryTimeout` (`_streaming.py`) is NOT one of these -- it's raised from
// Python, not across this boundary (see `cursor.py`'s own `RuntimeError` ->
// `QueryTimeout` translation, matched on `heartbeat.rs`'s stable
// `"Query exceeded {secs}s timeout"` message prefix), and stays that way.
// It was changed to additionally subclass `ArrowbricksError` (Python side)
// for a consistent single catch-all (`except ArrowbricksError` now catches
// every exception this package raises itself, timeout included) -- see
// `_streaming.py`'s own doc comment on that choice.
pyo3::create_exception!(
    _core,
    ArrowbricksError,
    pyo3::exceptions::PyRuntimeError,
    "Base class for every exception arrowbricks raises itself (as opposed to \
     some other library's exception bubbling up unchanged). Subclasses \
     RuntimeError, not Exception, so an `except RuntimeError` written before \
     this hierarchy existed keeps working unchanged -- see README.md's \
     \"Errors\" section."
);
pyo3::create_exception!(
    _core,
    TransientError,
    ArrowbricksError,
    "A retryable failure (network blip, connection reset, or a 5xx from \
     Databricks) that survived every internal retry (`retry_attempts`, \
     exponential backoff) before ever reaching Python. Backing off further \
     and trying again later is the right response -- retrying immediately \
     just repeats what already failed."
);
pyo3::create_exception!(
    _core,
    AuthError,
    ArrowbricksError,
    "The request was rejected as unauthorized/forbidden (HTTP 401/403), \
     even after every internal retry re-fetched a token from \
     `token_provider`. Treat the credential itself as bad/expired, not a \
     transient blip -- retrying with the same token will fail identically."
);
pyo3::create_exception!(
    _core,
    StatementError,
    ArrowbricksError,
    "The SQL statement itself failed or was canceled server-side (a \
     Databricks FAILED/CANCELED statement state, or a Thrift operation's \
     terminal error) -- bad SQL, a permissions error on the underlying \
     table, or a warehouse-side query failure. Retrying the identical \
     statement will fail identically; this is not a transport problem."
);

/// Maps an `ApiError` crossing the PyO3 boundary to the right exception
/// *type* (see the section doc comment above), not just a message -- used at
/// every `ApiError` -> `PyErr` conversion in this file instead of a bare
/// `PyRuntimeError::new_err(e.message)`. `kind` takes priority over
/// `transient`: a 401/403 is `transient: true` too (internally retryable --
/// each retry re-fetches a token), but once every retry is exhausted and
/// this function actually runs, `AuthError` is the more useful signal to a
/// caller than a generic "retryable" one.
pub(super) fn api_error_to_pyerr(e: ApiError) -> PyErr {
    match e.kind {
        ApiErrorKind::Auth => AuthError::new_err(e.message),
        ApiErrorKind::Statement => StatementError::new_err(e.message),
        ApiErrorKind::Other if e.transient => TransientError::new_err(e.message),
        ApiErrorKind::Other => ArrowbricksError::new_err(e.message),
    }
}
