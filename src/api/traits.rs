//! Debug formatting and identity for record handles.
//!
//! Equality and hashing use the snapshot address and the key within it.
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
                self.key == other.key && Arc::ptr_eq(&self.ocel.store, &other.ocel.store)
            }
        }

        impl Eq for $handle<'_> {}

        impl Hash for $handle<'_> {
            fn hash<H: Hasher>(&self, state: &mut H) {
                Arc::as_ptr(&self.ocel.store).hash(state);
                self.key.hash(state);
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use crate::{OCEL, Timestamp};

    #[test]
    fn handles_are_equal_by_identity_and_print_their_names() {
        let build = || {
            OCEL::builder()
                .object("o1", "order")
                .event("e1", "pay", Timestamp::from_unix_micros(0))
                .link("e1", "o1", Some("order"))
                .build()
                .unwrap()
        };
        let (ocel, other) = (build(), build());
        let clone = ocel.clone();
        let e1 = ocel.event("e1").unwrap();
        assert_eq!(e1, clone.event("e1").unwrap());
        assert_ne!(e1, other.event("e1").unwrap());
        assert_eq!(e1.links().next().unwrap().event(), e1);
        let set: HashSet<_> = [e1, clone.event("e1").unwrap()].into();
        assert_eq!(set.len(), 1);
        assert_eq!(
            format!("{e1:?}"),
            "Event { id: \"e1\", activity: \"pay\", time: Timestamp(0) }"
        );
        let link = e1.links().next().unwrap();
        assert_eq!(
            format!("{link:?}"),
            "Link { event: \"e1\", object: \"o1\", qualifier: Some(\"order\") }"
        );
        assert_eq!(
            format!("{ocel:?}"),
            "OCEL { events: 1, objects: 1, activities: 1, otypes: 1 }"
        );
    }
}
