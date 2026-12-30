//! Arrow-IPC stream bytes in and out of Python objects.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::arrow_ffi::{self, PyTable};
use crate::pipeline;

/// Writes any object implementing `__arrow_c_stream__` (a `Table`/
/// `RecordBatchReader` from this crate, arro3, pyarrow, or anything else
/// Arrow-C-Data-Interface-compatible) as Arrow-IPC stream bytes to `buf` (a
/// Python file-like object with a `.write(bytes)` method) -- always
/// uncompressed. See `_streaming.py`'s own `write_ipc_stream` (the
/// user-facing wrapper) for why uncompressed is the safe default.
#[pyfunction]
#[pyo3(signature = (stream, buf))]
pub(super) fn write_ipc_stream(stream: Bound<'_, PyAny>, buf: Bound<'_, PyAny>) -> PyResult<()> {
    let mut reader = arrow_ffi::import_stream(&stream)?;
    let schema = arrow_array::RecordBatchReader::schema(&reader);
    let mut sink = PythonWriter { buf, error: None };
    let result = (|| -> Result<(), arrow_schema::ArrowError> {
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut sink, &schema)?;
        for batch in reader.by_ref() {
            writer.write(&batch?)?;
        }
        writer.finish()
    })();
    if let Some(error) = sink.error {
        return Err(error);
    }
    result.map_err(|e| PyRuntimeError::new_err(format!("Arrow IPC write error: {e}")))
}

/// Stream directly to the caller without a whole-result Vec and Python copy.
/// Returning the accepted byte count lets Rust's write_all handle short writes.
struct PythonWriter<'py> {
    buf: Bound<'py, PyAny>,
    error: Option<PyErr>,
}

impl std::io::Write for PythonWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let bytes = &bytes[..bytes.len().min(1024 * 1024)];
        let result = self
            .buf
            .call_method1("write", (PyBytes::new(self.buf.py(), bytes),))
            .and_then(|value| {
                // Existing custom sinks sometimes return None after accepting all bytes.
                let written = if value.is_none() {
                    bytes.len()
                } else {
                    value.extract::<usize>()?
                };
                if written == 0 && !bytes.is_empty() || written > bytes.len() {
                    return Err(pyo3::exceptions::PyOSError::new_err(
                        "write() returned an invalid byte count",
                    ));
                }
                Ok(written)
            });
        result.map_err(|error| {
            self.error = Some(error);
            std::io::Error::other("Python output write failed")
        })
    }

    fn flush(&mut self) -> std::io::Result<()> {
        // Do not flush or close a file owned by the caller.
        Ok(())
    }
}

/// Read-side counterpart to `write_ipc_stream`: parses raw Arrow-IPC stream
/// bytes (e.g. a previously-downloaded chunk, or anything `write_ipc_stream`
/// itself wrote) back into a `Table`. No dependency needed regardless of
/// where the bytes came from -- backs `ReplayableArrowChunk`, which needs to
/// re-parse the same cached bytes on every `__arrow_c_stream__` call.
#[pyfunction]
#[pyo3(signature = (data))]
pub(super) fn read_ipc_stream(data: Bound<'_, PyBytes>) -> PyResult<PyTable> {
    let py = data.py();
    // The immutable Python bytes own the memory for as long as any decoded
    // array needs it, including arrays exported through the C Data Interface.
    // PyBackedBytes provides that ownership without copying or custom unsafe code.
    let blob = bytes::Bytes::from_owner(pyo3::pybacked::PyBackedBytes::from(data));
    let (batches, schema) = py
        .detach(|| pipeline::decode_ipc_stream(&blob))
        .map_err(|e| PyRuntimeError::new_err(e.message))?;
    PyTable::try_new(batches, schema)
}
