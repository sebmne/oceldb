//! Results as polars data frames.

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchIterator};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

/// What polars reads the columns from, with the Arrow PyCapsule interface.
#[pyclass(frozen)]
struct Columns(RecordBatch);

#[pymethods]
impl Columns {
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let batches = RecordBatchIterator::new([Ok(self.0.clone())], self.0.schema());
        let stream = FFI_ArrowArrayStream::new(Box::new(batches));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

/// Returns the columns as a `polars.DataFrame`.
///
/// The first call loads polars. `import oceldb` does not, as that would make
/// it many times slower.
pub(crate) fn data_frame(py: Python<'_>, batch: RecordBatch) -> PyResult<Bound<'_, PyAny>> {
    let polars = py.import("polars")?;
    polars.getattr("DataFrame")?.call1((Columns(batch),))
}
