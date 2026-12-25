//! Events, objects and what connects them.

use oceldb::OCEL;
use pyo3::exceptions::PyIndexError;
use pyo3::prelude::*;
use pyo3::types::{PyDateTime, PyDict};

use crate::convert::{datetime, effective, field_error, timestamp, value, values};
use crate::types::{Activity, OType, identity};

/// Something that happened at one time.
#[pyclass(frozen, eq, hash, module = "oceldb")]
pub(crate) struct Event {
    ocel: OCEL,
    index: usize,
}

identity!(Event);

impl Event {
    pub(crate) fn new(ocel: &OCEL, event: oceldb::Event<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            index: event.index(),
        }
    }

    fn handle(&self) -> PyResult<oceldb::Event<'_>> {
        let event = self.ocel.events().nth(self.index);
        event.ok_or_else(|| PyIndexError::new_err("no such event"))
    }
}

#[pymethods]
impl Event {
    /// The position in ``OCEL.events``, from 0.
    fn index(&self) -> usize {
        self.index
    }

    /// The ID, unique among the events of the log.
    fn id(&self) -> PyResult<&str> {
        Ok(self.handle()?.id())
    }

    /// When the event happened, in UTC.
    fn time<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        datetime(py, self.handle()?.time())
    }

    /// The activity, which declares the fields of the event.
    fn activity(&self) -> PyResult<Activity> {
        Ok(Activity::new(&self.ocel, self.handle()?.activity()))
    }

    /// The links to objects, in insertion order.
    fn links(&self) -> PyResult<Vec<Link>> {
        let links = self.handle()?.links();
        Ok(links.map(|link| Link::new(&self.ocel, link)).collect())
    }

    /// The value of a field, or ``None`` if the event has none.
    ///
    /// Raises ``KeyError`` if the activity does not declare the field.
    fn value<'py>(&self, py: Python<'py>, field: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
        let found = self.handle()?.value(field).map_err(field_error)?;
        found.map(|v| value(py, v)).transpose()
    }

    /// The values the event has, by field name.
    fn values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        values(py, self.handle()?.values())
    }

    fn __repr__(&self) -> PyResult<String> {
        let event = self.handle()?;
        let (id, activity, time) = (event.id(), event.activity().name(), event.time());
        Ok(format!("Event({id:?}, activity={activity:?}, time={time})"))
    }
}

/// Something that events involve, with values that change over time.
#[pyclass(frozen, eq, hash, module = "oceldb")]
pub(crate) struct Object {
    ocel: OCEL,
    index: usize,
}

identity!(Object);

impl Object {
    pub(crate) fn new(ocel: &OCEL, object: oceldb::Object<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            index: object.index(),
        }
    }

    fn handle(&self) -> PyResult<oceldb::Object<'_>> {
        let object = self.ocel.objects().nth(self.index);
        object.ok_or_else(|| PyIndexError::new_err("no such object"))
    }
}

#[pymethods]
impl Object {
    /// The position in ``OCEL.objects``, from 0.
    fn index(&self) -> usize {
        self.index
    }

    /// The ID, unique among the objects of the log.
    fn id(&self) -> PyResult<&str> {
        Ok(self.handle()?.id())
    }

    /// The type, which declares the fields of the object.
    fn otype(&self) -> PyResult<OType> {
        Ok(OType::new(&self.ocel, self.handle()?.otype()))
    }

    /// The links to events, in time order.
    fn links(&self) -> PyResult<Vec<Link>> {
        let links = self.handle()?.links();
        Ok(links.map(|link| Link::new(&self.ocel, link)).collect())
    }

    /// The trace of the object: its events in the order of the log, each once.
    fn trace(&self) -> PyResult<Vec<Event>> {
        let events = self.handle()?.trace();
        Ok(events.map(|event| Event::new(&self.ocel, event)).collect())
    }

    /// The relations that start at the object, or that end there.
    fn relations(&self, direction: Direction) -> PyResult<Vec<Relation>> {
        let relations = self.handle()?.relations(match direction {
            Direction::Outgoing => oceldb::Direction::Outgoing,
            Direction::Incoming => oceldb::Direction::Incoming,
        });
        Ok(relations.map(|r| Relation::new(&self.ocel, r)).collect())
    }

    /// The value of a field at a time, or ``None`` if it has none then.
    ///
    /// Raises ``KeyError`` if the type does not declare the field.
    fn value_at<'py>(
        &self,
        field: &str,
        time: &Bound<'py, PyDateTime>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let object = self.handle()?;
        let found = object.value_at(field, timestamp(time)?);
        let found = found.map_err(field_error)?;
        found.map(|v| value(time.py(), v)).transpose()
    }

    /// The values the object has at a time, by field name.
    fn values_at<'py>(&self, time: &Bound<'py, PyDateTime>) -> PyResult<Bound<'py, PyDict>> {
        values(time.py(), self.handle()?.values_at(timestamp(time)?))
    }

    /// Every value of a field with the time from which it holds.
    ///
    /// The time of an initial value is ``None``. Raises ``KeyError`` if the
    /// type does not declare the field.
    #[allow(clippy::type_complexity)]
    fn history<'py>(
        &self,
        py: Python<'py>,
        field: &str,
    ) -> PyResult<Vec<(Option<Bound<'py, PyAny>>, Bound<'py, PyAny>)>> {
        let history = self.handle()?.history(field).map_err(field_error)?;
        history
            .map(|(time, v)| Ok((effective(py, time)?, value(py, v)?)))
            .collect()
    }

    fn __repr__(&self) -> PyResult<String> {
        let object = self.handle()?;
        let (id, otype) = (object.id(), object.otype().name());
        Ok(format!("Object({id:?}, otype={otype:?})"))
    }
}

/// Which end of a relation an object is.
#[pyclass(frozen, eq, hash, from_py_object, module = "oceldb")]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Direction {
    /// The object is the source.
    Outgoing,
    /// The object is the target.
    Incoming,
}

/// The participation of an object in an event.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Link {
    ocel: OCEL,
    event: usize,
    object: usize,
    qualifier: Option<String>,
}

impl Link {
    fn new(ocel: &OCEL, link: oceldb::Link<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            event: link.event().index(),
            object: link.object().index(),
            qualifier: link.qualifier().map(str::to_owned),
        }
    }
}

#[pymethods]
impl Link {
    /// The event of the link.
    fn event(&self) -> Event {
        Event {
            ocel: self.ocel.clone(),
            index: self.event,
        }
    }

    /// The object of the link.
    fn object(&self) -> Object {
        Object {
            ocel: self.ocel.clone(),
            index: self.object,
        }
    }

    /// The role of the object, or ``None`` if the log names none.
    fn qualifier(&self) -> Option<&str> {
        self.qualifier.as_deref()
    }

    fn __repr__(&self) -> PyResult<String> {
        let (event, object) = (self.event(), self.object());
        let qualifier = quoted(self.qualifier());
        let (event, object) = (event.id()?, object.id()?);
        Ok(format!(
            "Link({event:?}, {object:?}, qualifier={qualifier})"
        ))
    }
}

/// A connection from one object to another.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Relation {
    ocel: OCEL,
    source: usize,
    target: usize,
    qualifier: Option<String>,
}

impl Relation {
    fn new(ocel: &OCEL, relation: oceldb::Relation<'_>) -> Self {
        Self {
            ocel: ocel.clone(),
            source: relation.source().index(),
            target: relation.target().index(),
            qualifier: relation.qualifier().map(str::to_owned),
        }
    }
}

#[pymethods]
impl Relation {
    /// The object the relation starts at.
    fn source(&self) -> Object {
        Object {
            ocel: self.ocel.clone(),
            index: self.source,
        }
    }

    /// The object the relation leads to.
    fn target(&self) -> Object {
        Object {
            ocel: self.ocel.clone(),
            index: self.target,
        }
    }

    /// The kind of relation, or ``None`` if the log names none.
    fn qualifier(&self) -> Option<&str> {
        self.qualifier.as_deref()
    }

    fn __repr__(&self) -> PyResult<String> {
        let (source, target) = (self.source(), self.target());
        let qualifier = quoted(self.qualifier());
        let (source, target) = (source.id()?, target.id()?);
        Ok(format!(
            "Relation({source:?}, {target:?}, qualifier={qualifier})"
        ))
    }
}

fn quoted(qualifier: Option<&str>) -> String {
    qualifier.map_or("None".to_owned(), |q| format!("{q:?}"))
}
