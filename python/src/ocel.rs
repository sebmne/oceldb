//! `OCEL`: the log and its entry points.

use std::path::PathBuf;

use pyo3::prelude::*;

use crate::builder::Builder;
use crate::convert::{html, text};
use crate::frame::data_frame;
use crate::io::{Importer, import_error};
use crate::records::{Event, Object};
use crate::sequences::{Activities, Events, OTypes, Objects};
use crate::types::{Activity, OType};

/// An immutable object-centric event log.
///
/// Printing a log shows its activities and object types.
#[pyclass(frozen, module = "oceldb", name = "OCEL")]
pub(crate) struct Ocel(pub(crate) oceldb::OCEL);

#[pymethods]
impl Ocel {
    /// Reads an OCEL 2.0 file (JSON, XML, SQLite) or an XES file.
    ///
    /// The extension selects the format. Warnings are discarded, use
    /// ``importer`` to see them.
    ///
    /// Raises ``RejectedError`` if the file breaks a rule, ``ValueError`` for
    /// an unknown extension and ``OSError`` if reading fails.
    #[staticmethod]
    fn read(py: Python<'_>, path: PathBuf) -> PyResult<Self> {
        let ocel = py.detach(|| oceldb::OCEL::read(path));
        ocel.map(Self).map_err(|e| import_error(py, e))
    }

    /// Returns an importer, for import options and a report of warnings.
    #[staticmethod]
    fn importer() -> Importer {
        Importer(oceldb::OCEL::importer())
    }

    /// Returns a builder, for a log from records of your program.
    #[staticmethod]
    fn builder() -> Builder {
        Builder::new()
    }

    /// Opens a store that ``Importer.import_to``, ``OCELBuilder.write`` or
    /// ``Filter.write`` has written.
    ///
    /// Only open stores you trust, and keep their files unchanged.
    #[staticmethod]
    fn open(py: Python<'_>, dir: PathBuf) -> PyResult<Self> {
        Ok(Self(py.detach(|| oceldb::OCEL::open(dir))?))
    }

    /// Writes the log as an OCEL 2.0 file. The extension selects the format.
    fn export(&self, py: Python<'_>, path: PathBuf) -> PyResult<()> {
        Ok(py.detach(|| self.0.export(path))?)
    }

    /// The events in time order.
    fn events(&self) -> Events {
        Events::new(&self.0, None)
    }

    /// The event with this ID, or ``None``.
    fn event(&self, id: &str) -> Option<Event> {
        self.0.event(id).map(|e| Event::new(&self.0, e))
    }

    /// The objects, grouped by type.
    fn objects(&self) -> Objects {
        Objects::new(&self.0, None)
    }

    /// The object with this ID, or ``None``.
    fn object(&self, id: &str) -> Option<Object> {
        self.0.object(id).map(|o| Object::new(&self.0, o))
    }

    /// The activities in order of first mention.
    fn activities(&self) -> Activities {
        Activities::new(&self.0)
    }

    /// The activity with this name, or ``None``.
    fn activity(&self, name: &str) -> Option<Activity> {
        self.0.activity(name).map(|a| Activity::new(&self.0, a))
    }

    /// The object types in order of first mention.
    fn otypes(&self) -> OTypes {
        OTypes::new(&self.0)
    }

    /// The object type with this name, or ``None``.
    fn otype(&self, name: &str) -> Option<OType> {
        self.0.otype(name).map(|t| OType::new(&self.0, t))
    }

    /// Count how many times one activity directly follows another, for each
    /// object type.
    ///
    /// The columns are ``otype``, ``source``, ``target`` and ``count``. A missing
    /// source means that traces start at the target, and a missing target that
    /// they end at the source.
    fn directly_follows_graph<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        data_frame(py, py.detach(|| self.0.directly_follows_graph()))
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        text(py, &self.0)
    }

    fn _repr_html_(&self) -> String {
        html(&self.0)
    }
}
