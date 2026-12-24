//! `OCELBuilder`: a log from records.

use std::path::PathBuf;
use std::sync::Mutex;

use oceldb::{BuildError as Error, EffectiveTime, OCELBuilder as Inner, Value};
use pyo3::create_exception;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDateTime, PyFloat, PyInt, PyString};

use crate::convert::{data_type, timestamp};
use crate::ocel::Ocel;

create_exception!(
    oceldb,
    BuildError,
    PyValueError,
    "The records do not form a log, such as a link to an unknown ID."
);

pub(crate) fn build_error(error: Error) -> PyErr {
    match error {
        Error::Io(error) => error.into(),
        error => BuildError::new_err(error.to_string()),
    }
}

/// Collects the records of a new log.
///
/// Records can be added in any order. Every method changes this builder and
/// returns it, so calls can be chained or stand on their own. The input is
/// checked by ``build`` or ``write``, after which the builder is used up.
#[pyclass(frozen, module = "oceldb", name = "OCELBuilder")]
pub(crate) struct Builder(Mutex<Option<Inner>>);

type This<'py> = PyResult<Bound<'py, Builder>>;

impl Builder {
    pub(crate) fn new() -> Self {
        Self(Mutex::new(Some(Inner::default())))
    }

    fn take(&self) -> PyResult<Inner> {
        let inner = self
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        inner.ok_or_else(|| PyValueError::new_err("this builder has built its log already"))
    }
}

fn add<'py>(this: Bound<'py, Builder>, step: impl FnOnce(Inner) -> Inner) -> This<'py> {
    let next = step(this.get().take()?);
    *this
        .get()
        .0
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some(next);
    Ok(this)
}

/// Runs a step with a value that borrows a Python text.
fn with_value<T>(value: &Bound<'_, PyAny>, run: impl FnOnce(Value<'_>) -> T) -> PyResult<T> {
    // A bool is an int in Python.
    if value.is_instance_of::<PyBool>() {
        Ok(run(Value::Boolean(value.extract()?)))
    } else if value.is_instance_of::<PyInt>() {
        Ok(run(Value::Integer(value.extract()?)))
    } else if value.is_instance_of::<PyFloat>() {
        Ok(run(Value::Float(value.extract()?)))
    } else if value.is_instance_of::<PyString>() {
        Ok(run(Value::String(&value.extract::<String>()?)))
    } else if let Ok(time) = value.cast::<PyDateTime>() {
        Ok(run(Value::Time(timestamp(time)?)))
    } else {
        let name = value.get_type().name()?;
        let message = format!("a field cannot have a value of type {name}");
        Err(PyTypeError::new_err(message))
    }
}

#[pymethods]
impl Builder {
    /// Sets how many bytes are buffered before the builder uses the disk.
    fn memory_limit(slf: Bound<'_, Self>, bytes: usize) -> This<'_> {
        add(slf, |b| b.memory_limit(bytes))
    }

    /// Declares an activity without fields or events.
    fn activity<'py>(slf: Bound<'py, Self>, name: &str) -> This<'py> {
        add(slf, |b| b.activity(name))
    }

    /// Declares an object type without fields or objects.
    fn otype<'py>(slf: Bound<'py, Self>, name: &str) -> This<'py> {
        add(slf, |b| b.otype(name))
    }

    /// Declares a field of an activity, with a type such as ``"float"``.
    #[pyo3(signature = (activity, name, data_type))]
    fn event_field<'py>(
        slf: Bound<'py, Self>,
        activity: &str,
        name: &str,
        data_type: &str,
    ) -> This<'py> {
        let data_type = self::data_type(data_type)?;
        add(slf, |b| b.event_field(activity, name, data_type))
    }

    /// Declares a field of an object type, with a type such as ``"string"``.
    #[pyo3(signature = (otype, name, data_type))]
    fn object_field<'py>(
        slf: Bound<'py, Self>,
        otype: &str,
        name: &str,
        data_type: &str,
    ) -> This<'py> {
        let data_type = self::data_type(data_type)?;
        add(slf, |b| b.object_field(otype, name, data_type))
    }

    /// Adds an event.
    fn event<'py>(
        slf: Bound<'py, Self>,
        id: &str,
        activity: &str,
        time: &Bound<'py, PyDateTime>,
    ) -> This<'py> {
        let time = timestamp(time)?;
        add(slf, |b| b.event(id, activity, time))
    }

    /// Adds an object.
    fn object<'py>(slf: Bound<'py, Self>, id: &str, otype: &str) -> This<'py> {
        add(slf, |b| b.object(id, otype))
    }

    /// Links an event to an object.
    #[pyo3(signature = (event, object, qualifier=None))]
    fn link<'py>(
        slf: Bound<'py, Self>,
        event: &str,
        object: &str,
        qualifier: Option<&str>,
    ) -> This<'py> {
        add(slf, |b| b.link(event, object, qualifier))
    }

    /// Relates a source object to a target object.
    #[pyo3(signature = (source, target, qualifier=None))]
    fn relation<'py>(
        slf: Bound<'py, Self>,
        source: &str,
        target: &str,
        qualifier: Option<&str>,
    ) -> This<'py> {
        add(slf, |b| b.relation(source, target, qualifier))
    }

    /// Sets the value of an event for a declared field.
    fn event_value<'py>(
        slf: Bound<'py, Self>,
        event: &str,
        name: &str,
        value: &Bound<'py, PyAny>,
    ) -> This<'py> {
        with_value(value, |value| {
            add(slf, |b| b.event_value(event, name, value))
        })?
    }

    /// Adds a value of an object that applies from a time on. ``None`` is
    /// before every time.
    fn object_value<'py>(
        slf: Bound<'py, Self>,
        object: &str,
        name: &str,
        time: Option<&Bound<'py, PyDateTime>>,
        value: &Bound<'py, PyAny>,
    ) -> This<'py> {
        let time = match time {
            None => EffectiveTime::Initial,
            Some(time) => timestamp(time)?.into(),
        };
        with_value(value, |value| {
            add(slf, |b| b.object_value(object, name, time, value))
        })?
    }

    /// Builds a temporary log.
    ///
    /// Raises ``BuildError`` if the records do not form a log.
    fn build(&self, py: Python<'_>) -> PyResult<Ocel> {
        let inner = self.take()?;
        py.detach(|| inner.build()).map(Ocel).map_err(build_error)
    }

    /// Builds a log in a new store at ``dir``, for ``OCEL.open``.
    fn write(&self, py: Python<'_>, dir: PathBuf) -> PyResult<Ocel> {
        let inner = self.take()?;
        let ocel = py.detach(|| inner.write(dir));
        ocel.map(Ocel).map_err(build_error)
    }
}
