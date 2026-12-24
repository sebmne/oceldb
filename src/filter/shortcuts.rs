//! Short forms of common rules, written in terms of the others.

use std::ops::RangeBounds;

use super::Filter;
use crate::Timestamp;

impl Filter<'_> {
    /// Keeps only the events of these activities.
    ///
    /// The log must declare all of them. An empty list keeps nothing.
    pub fn keep_activities(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.keep_events(|event| event.activity().is_in(names))
    }

    /// Removes the events of these activities.
    ///
    /// The log must declare all of them.
    pub fn remove_activities(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.remove_events(|event| event.activity().is_in(names))
    }

    /// Keeps only the objects of these types.
    ///
    /// The log must declare all of them. An empty list keeps nothing.
    pub fn keep_otypes(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.keep_objects(|object| object.otype().is_in(names))
    }

    /// Removes the objects of these types.
    ///
    /// The log must declare all of them.
    pub fn remove_otypes(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.remove_objects(|object| object.otype().is_in(names))
    }

    /// Keeps only the events in a range of time.
    ///
    /// `start..end` excludes the end and `start..=end` includes it. The
    /// histories of the remaining objects stay complete, also outside of
    /// this range.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Filter, OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "ship", t(20))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .build()?;
    ///
    /// let early = Filter::new(&ocel).during(..t(20)).collect()?;
    /// assert!(early.event("e1").is_some());
    /// assert!(early.event("e2").is_none());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn during(&self, range: impl RangeBounds<Timestamp>) -> Self {
        self.keep_events(|event| event.during(range).exists())
    }
}
