//! The iterator [`Trace`].

use crate::{Event, Links};

/// An iterator over the events of an object in the order of [`OCEL::events`].
///
/// Returned by [`Object::trace`]. Each event occurs once, however many links
/// it has to the object. The number of events is only known at the end, because
/// repeated links are skipped on the way.
///
/// [`OCEL::events`]: crate::OCEL::events
/// [`Object::trace`]: crate::Object::trace
pub struct Trace<'a> {
    links: Links<'a>,
    last: Option<Event<'a>>,
}

impl<'a> Trace<'a> {
    pub(crate) fn new(links: Links<'a>) -> Self {
        Self { links, last: None }
    }
}

impl<'a> Iterator for Trace<'a> {
    type Item = Event<'a>;

    #[inline]
    fn next(&mut self) -> Option<Event<'a>> {
        // Links to the same event are next to each other.
        let mut events = self.links.by_ref().map(|link| link.event());
        let next = events.find(|&event| Some(event) != self.last)?;
        self.last = Some(next);
        self.last
    }
}
