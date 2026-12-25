//! The iterator [`Trace`].

use std::ops::{Bound, RangeBounds};

use crate::store::EventRow;
use crate::{Event, OCEL, Timestamp};

/// An iterator over the events of an object in the order of [`OCEL::events`].
///
/// Returned by [`Object::trace`]. Each event occurs once, however many links
/// it has to the object. The number of events is only known at the end, because
/// repeated links are skipped on the way.
///
/// [`Object::trace`]: crate::Object::trace
#[derive(Clone)]
pub struct Trace<'a> {
    ocel: &'a OCEL,
    /// The events that are left, once for each link. Those of the same event
    /// are next to each other.
    events: &'a [EventRow],
}

impl<'a> Trace<'a> {
    pub(crate) fn new(ocel: &'a OCEL, events: &'a [EventRow]) -> Self {
        Self { ocel, events }
    }

    /// Keeps the events before this time, which is excluded.
    ///
    /// This finds the place of the time without a look at every event.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "place", t(10))
    ///     .event("e2", "pay", t(20))
    ///     .event("e3", "ship", t(30))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    /// let trace = ocel.object("o1").unwrap().trace();
    ///
    /// let before = trace.clone().before(t(30)).last();
    /// assert_eq!(before.unwrap().id(), "e2");
    /// assert_eq!(trace.during(t(10)..t(30)).count(), 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn before(self, time: Timestamp) -> Self {
        let events = &self.events[..self.place(|t| t < time)];
        Self { events, ..self }
    }

    /// Keeps the events after this time, which is excluded.
    pub fn after(self, time: Timestamp) -> Self {
        let events = &self.events[self.place(|t| t <= time)..];
        Self { events, ..self }
    }

    /// Keeps the events in a range of time.
    ///
    /// `start..end` excludes the end and `start..=end` includes it. A range
    /// without a start or an end is open on that side.
    pub fn during(self, range: impl RangeBounds<Timestamp>) -> Self {
        let start = match range.start_bound() {
            Bound::Included(&start) => self.place(|t| t < start),
            Bound::Excluded(&start) => self.place(|t| t <= start),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&end) => self.place(|t| t <= end),
            Bound::Excluded(&end) => self.place(|t| t < end),
            Bound::Unbounded => self.events.len(),
        };
        // A range can end before it starts.
        let events = &self.events[start.min(end)..end];
        Self { events, ..self }
    }

    /// The first place whose time is not that early.
    fn place(&self, is_early: impl Fn(Timestamp) -> bool) -> usize {
        let times = &self.ocel.store.events.time;
        self.events
            .partition_point(|&event| is_early(times.get(event)))
    }

    fn event(&self, row: EventRow) -> Event<'a> {
        let ocel = self.ocel;
        Event { ocel, row }
    }
}

impl<'a> Iterator for Trace<'a> {
    type Item = Event<'a>;

    #[inline]
    fn next(&mut self) -> Option<Event<'a>> {
        let &next = self.events.first()?;
        let links = self.events.iter().take_while(|&&event| event == next);
        self.events = &self.events[links.count()..];
        Some(self.event(next))
    }

    /// Does not read the events before.
    #[inline]
    fn last(mut self) -> Option<Event<'a>> {
        self.next_back()
    }
}

impl<'a> DoubleEndedIterator for Trace<'a> {
    #[inline]
    fn next_back(&mut self) -> Option<Event<'a>> {
        let &last = self.events.last()?;
        let links = self.events.iter().rev().take_while(|&&event| event == last);
        self.events = &self.events[..self.events.len() - links.count()];
        Some(self.event(last))
    }
}
