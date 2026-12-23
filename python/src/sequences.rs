//! What `OCEL.events` and its siblings return: sequences that print as a
//! table and can be iterated many times.

use oceldb::OCEL;
use pyo3::prelude::*;

use crate::convert::{html, text};
use crate::records::{Event, Object};
use crate::types::{Activity, OType, activity, otype};

/// The methods of a sequence whose `handles` are the Rust iterator, and the
/// class of its Python iterator. The last argument makes an item from the
/// sequence, the position in it and the Rust handle.
macro_rules! sequence {
    ($class:ident, $iterator:ident, $item:ident, |$sequence:ident, $index:ident, $handle:ident| $new:expr) => {
        #[pymethods]
        impl $class {
            fn __len__(&self) -> PyResult<usize> {
                Ok(self.handles()?.len())
            }

            fn __iter__(&self) -> $iterator {
                $iterator {
                    sequence: self.clone(),
                    next: 0,
                }
            }

            fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
                text(py, self.handles()?)
            }

            fn _repr_html_(&self) -> PyResult<String> {
                Ok(html(self.handles()?))
            }
        }

        #[pyclass(module = "oceldb")]
        pub(crate) struct $iterator {
            sequence: $class,
            next: usize,
        }

        #[pymethods]
        impl $iterator {
            fn __iter__(this: PyRef<'_, Self>) -> PyRef<'_, Self> {
                this
            }

            fn __next__(&mut self) -> PyResult<Option<$item>> {
                let ($sequence, $index) = (&self.sequence, self.next);
                let handle = $sequence.handles()?.nth($index);
                let item = handle.map(|$handle| $new);
                self.next += usize::from(item.is_some());
                Ok(item)
            }
        }
    };
}

pub(crate) use sequence;

sequence!(Events, EventIterator, Event, |of, _index, handle| {
    Event::new(&of.ocel, handle)
});
sequence!(Objects, ObjectIterator, Object, |of, _index, handle| {
    Object::new(&of.ocel, handle)
});
sequence!(
    Activities,
    ActivityIterator,
    Activity,
    |of, _index, handle| Activity::new(&of.ocel, handle)
);
sequence!(OTypes, OTypeIterator, OType, |of, _index, handle| {
    OType::new(&of.ocel, handle)
});

/// Events in time order, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct Events {
    ocel: OCEL,
    /// Only the events of this activity.
    activity: Option<String>,
}

impl Events {
    pub(crate) fn new(ocel: &OCEL, activity: Option<String>) -> Self {
        let ocel = ocel.clone();
        Self { ocel, activity }
    }

    fn handles(&self) -> PyResult<oceldb::Events<'_>> {
        match &self.activity {
            None => Ok(self.ocel.events()),
            Some(name) => Ok(activity(&self.ocel, name)?.events()),
        }
    }
}

/// Objects, grouped by type, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct Objects {
    ocel: OCEL,
    /// Only the objects of this type.
    otype: Option<String>,
}

impl Objects {
    pub(crate) fn new(ocel: &OCEL, otype: Option<String>) -> Self {
        let ocel = ocel.clone();
        Self { ocel, otype }
    }

    fn handles(&self) -> PyResult<oceldb::Objects<'_>> {
        match &self.otype {
            None => Ok(self.ocel.objects()),
            Some(name) => Ok(otype(&self.ocel, name)?.objects()),
        }
    }
}

/// Activities in order of first mention, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct Activities {
    ocel: OCEL,
}

impl Activities {
    pub(crate) fn new(ocel: &OCEL) -> Self {
        let ocel = ocel.clone();
        Self { ocel }
    }

    fn handles(&self) -> PyResult<oceldb::Activities<'_>> {
        Ok(self.ocel.activities())
    }
}

/// Object types in order of first mention, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct OTypes {
    ocel: OCEL,
}

impl OTypes {
    pub(crate) fn new(ocel: &OCEL) -> Self {
        let ocel = ocel.clone();
        Self { ocel }
    }

    fn handles(&self) -> PyResult<oceldb::OTypes<'_>> {
        Ok(self.ocel.otypes())
    }
}
