//! Import with options, its report and its errors.

use std::path::PathBuf;

use oceldb::io::import::{self, ImportError};
use pyo3::create_exception;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::ocel::Ocel;

create_exception!(
    oceldb,
    RejectedError,
    PyValueError,
    "The file breaks a rule, named by ``issue`` and described by ``detail``."
);

/// Configures how files become logs.
///
/// Every option returns a new importer, so one can be used for many files.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Importer(pub(crate) import::Importer);

#[pymethods]
impl Importer {
    /// Sets how many bytes are buffered before the import uses the disk.
    fn memory_limit(&self, bytes: usize) -> Self {
        Self(self.0.clone().memory_limit(bytes))
    }

    /// Sets whether object values at 1970-01-01T00:00:00Z are initial values.
    fn epoch_is_initial(&self, yes: bool) -> Self {
        Self(self.0.clone().epoch_is_initial(yes))
    }

    /// Sets whether to skip invalid parts of a file and count them in the report,
    /// instead of rejecting the file.
    fn skip_invalid(&self, yes: bool) -> Self {
        Self(self.0.clone().skip_invalid(yes))
    }

    /// Sets the object type that the cases of an XES log get.
    fn case_type(&self, name: &str) -> Self {
        Self(self.0.clone().case_type(name))
    }

    /// Imports a file into a temporary log and returns it with its report.
    fn import_(&self, py: Python<'_>, path: PathBuf) -> PyResult<(Ocel, Report)> {
        let result = py.detach(|| self.0.import(path));
        let (ocel, report) = result.map_err(|e| import_error(py, e))?;
        Ok((Ocel(ocel), Report(report)))
    }

    /// Imports a file into a new store at ``dir``, for ``OCEL.open``.
    fn import_to(&self, py: Python<'_>, path: PathBuf, dir: PathBuf) -> PyResult<(Ocel, Report)> {
        let result = py.detach(|| self.0.import_to(path, dir));
        let (ocel, report) = result.map_err(|e| import_error(py, e))?;
        Ok((Ocel(ocel), Report(report)))
    }
}

/// The warnings of one import.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Report(import::Report);

#[pymethods]
impl Report {
    /// One warning for each kind of issue.
    fn warnings(&self) -> Vec<Warning> {
        let warnings = self.0.warnings().iter();
        warnings.map(|w| Warning(w.clone())).collect()
    }

    /// How often an issue occurred, by its code such as ``"local-time"``.
    fn count(&self, issue: &str) -> u64 {
        let mut warnings = self.0.warnings().iter();
        warnings
            .find(|w| w.issue.code() == issue)
            .map_or(0, |w| w.count)
    }

    fn __repr__(&self) -> String {
        let warnings = self.warnings();
        let warnings: Vec<_> = warnings.iter().map(Warning::__repr__).collect();
        format!("Report([{}])", warnings.join(", "))
    }
}

/// How often an issue occurred, with up to three examples.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Warning(import::Warning);

#[pymethods]
impl Warning {
    /// The code of the issue, such as ``"local-time"``.
    #[getter]
    fn issue(&self) -> &'static str {
        self.0.issue.code()
    }

    /// All occurrences, not only the examples.
    #[getter]
    fn count(&self) -> u64 {
        self.0.count
    }

    /// Descriptions of the first occurrences.
    #[getter]
    fn examples(&self) -> Vec<String> {
        self.0.examples.clone()
    }

    fn __repr__(&self) -> String {
        format!("Warning({}: {})", self.0.issue, self.0.count)
    }
}

pub(crate) fn import_error(py: Python<'_>, error: ImportError) -> PyErr {
    match error {
        ImportError::Rejected { issue, detail } => {
            let error = RejectedError::new_err(format!("{issue}: {detail}"));
            let value = error.value(py);
            let set = value.setattr("issue", issue.code());
            match set.and_then(|()| value.setattr("detail", detail)) {
                Ok(()) => error,
                Err(other) => other,
            }
        }
        ImportError::Io(error) => error.into(),
        other => PyValueError::new_err(other.to_string()),
    }
}
