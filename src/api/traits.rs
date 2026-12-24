//! Debug formatting and identity for record handles.
//!
//! Equality and hashing use the address of the log and the key within it.
//! Both operations leave the mapped columns untouched. Cloning an [`OCEL`]
//! preserves the address. Reopening its directory gives the new log a
//! distinct identity, as in [`FieldError::OtherLog`](crate::FieldError::OtherLog).

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::{Activity, Event, Field, Link, OCEL, OType, Object, Relation};

/// Equality and hashing by (log, key) for handles with a `key` field.
macro_rules! identity {
    ($($handle:ident),*) => {$(
        impl PartialEq for $handle<'_> {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                self.row == other.row && Arc::ptr_eq(&self.ocel.store, &other.ocel.store)
            }
        }

        impl Eq for $handle<'_> {}

        impl Hash for $handle<'_> {
            fn hash<H: Hasher>(&self, state: &mut H) {
                Arc::as_ptr(&self.ocel.store).hash(state);
                self.row.hash(state);
            }
        }
    )*};
}

identity!(Event, Object, Activity, OType, Field, Link, Relation);

impl fmt::Debug for OCEL {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OCEL")
            .field("events", &self.events().len())
            .field("objects", &self.objects().len())
            .field("activities", &self.activities().len())
            .field("otypes", &self.otypes().len())
            .finish()
    }
}

impl fmt::Debug for Event<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Event")
            .field("id", &self.id())
            .field("activity", &self.activity().name())
            .field("time", &self.time())
            .finish()
    }
}

impl fmt::Debug for Object<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Object")
            .field("id", &self.id())
            .field("otype", &self.otype().name())
            .finish()
    }
}

impl fmt::Debug for Activity<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Activity").field(&self.name()).finish()
    }
}

impl fmt::Debug for OType<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("OType").field(&self.name()).finish()
    }
}

impl fmt::Debug for Field<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Field")
            .field("name", &self.name())
            .field("data_type", &self.data_type())
            .finish()
    }
}

impl fmt::Debug for Link<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("event", &self.event().id())
            .field("object", &self.object().id())
            .field("qualifier", &self.qualifier())
            .finish()
    }
}

impl fmt::Debug for Relation<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relation")
            .field("source", &self.source().id())
            .field("target", &self.target().id())
            .field("qualifier", &self.qualifier())
            .finish()
    }
}
