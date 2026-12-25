//! Activities, object types and the fields they declare.

use oceldb::OCEL;
use pyo3::exceptions::PyKeyError;
use pyo3::prelude::*;

use crate::sequences::{Events, Objects};

/// Equality and hashing of the Rust handles, which compare the log and the
/// position in it.
macro_rules! identity {
    ($class:ident) => {
        impl PartialEq for $class {
            fn eq(&self, other: &Self) -> bool {
                self.handle().ok() == other.handle().ok()
            }
        }

        impl std::hash::Hash for $class {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.handle().ok().hash(state);
            }
        }
    };
}
pub(crate) use identity;

/// A kind of event.
#[pyclass(frozen, eq, hash, module = "oceldb")]
pub(crate) struct Activity {
    ocel: OCEL,
    name: String,
}

identity!(Activity);

impl Activity {
    pub(crate) fn new(ocel: &OCEL, activity: oceldb::Activity<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            name: activity.name().to_owned(),
        }
    }

    fn handle(&self) -> PyResult<oceldb::Activity<'_>> {
        activity(&self.ocel, &self.name)
    }
}

pub(crate) fn activity<'a>(ocel: &'a OCEL, name: &str) -> PyResult<oceldb::Activity<'a>> {
    let activity = ocel.activity(name);
    activity.ok_or_else(|| PyKeyError::new_err(name.to_owned()))
}

#[pymethods]
impl Activity {
    /// The position in ``OCEL.activities``, from 0.
    fn index(&self) -> PyResult<usize> {
        Ok(self.handle()?.index())
    }

    /// The name, unique among the activities of the log.
    fn name(&self) -> &str {
        &self.name
    }

    /// The events with this activity, in time order.
    fn events(&self) -> Events {
        Events::new(&self.ocel, Some(self.name.clone()))
    }

    /// The fields that events with this activity can have.
    fn fields(&self) -> PyResult<Vec<Field>> {
        Ok(self.handle()?.fields().map(Field::new).collect())
    }

    /// The field with this name, or ``None``.
    fn field(&self, name: &str) -> PyResult<Option<Field>> {
        Ok(self.handle()?.field(name).map(Field::new))
    }

    fn __repr__(&self) -> String {
        format!("Activity({:?})", self.name)
    }
}

/// A kind of object.
#[pyclass(frozen, eq, hash, module = "oceldb")]
pub(crate) struct OType {
    ocel: OCEL,
    name: String,
}

identity!(OType);

impl OType {
    pub(crate) fn new(ocel: &OCEL, otype: oceldb::OType<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            name: otype.name().to_owned(),
        }
    }

    fn handle(&self) -> PyResult<oceldb::OType<'_>> {
        otype(&self.ocel, &self.name)
    }
}

pub(crate) fn otype<'a>(ocel: &'a OCEL, name: &str) -> PyResult<oceldb::OType<'a>> {
    let otype = ocel.otype(name);
    otype.ok_or_else(|| PyKeyError::new_err(name.to_owned()))
}

#[pymethods]
impl OType {
    /// The position in ``OCEL.otypes``, from 0.
    fn index(&self) -> PyResult<usize> {
        Ok(self.handle()?.index())
    }

    /// The name, unique among the object types of the log.
    fn name(&self) -> &str {
        &self.name
    }

    /// The objects of this type, in insertion order.
    fn objects(&self) -> Objects {
        Objects::new(&self.ocel, Some(self.name.clone()))
    }

    /// The fields that objects of this type can have.
    fn fields(&self) -> PyResult<Vec<Field>> {
        Ok(self.handle()?.fields().map(Field::new).collect())
    }

    /// The field with this name, or ``None``.
    fn field(&self, name: &str) -> PyResult<Option<Field>> {
        Ok(self.handle()?.field(name).map(Field::new))
    }

    fn __repr__(&self) -> String {
        format!("OType({:?})", self.name)
    }
}

/// An attribute that an activity or object type declares.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Field {
    name: String,
    data_type: String,
}

impl Field {
    fn new(field: oceldb::Field<'_>) -> Self {
        Self {
            name: field.name().to_owned(),
            data_type: field.data_type().to_string(),
        }
    }
}

#[pymethods]
impl Field {
    /// The name, unique among the fields of its declaration.
    fn name(&self) -> &str {
        &self.name
    }

    /// ``"integer"``, ``"float"``, ``"boolean"``, ``"string"`` or ``"time"``.
    fn data_type(&self) -> &str {
        &self.data_type
    }

    fn __repr__(&self) -> String {
        format!("Field({:?}, {:?})", self.name, self.data_type)
    }
}
