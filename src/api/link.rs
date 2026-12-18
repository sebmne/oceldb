//! [`Link`], an event–object link (E2O), and the iterator [`Links`].

use crate::store::{E, Key, L, O, Walk};
use crate::{Event, OCEL, Object};

/// One recorded association between an event and an object (E2O).
///
/// [`Event::links`] and [`Object::links`] expose the same occurrence from
/// opposite sides. Two recorded occurrences remain distinct even if their
/// endpoints and qualifiers match. Reading either endpoint uses the keys
/// already held by the handle.
///
/// # Examples
///
/// ```
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .link("e1", "o1", Some("order"))
///     .build()?;
///
/// let link = ocel.event("e1").unwrap().links().next().unwrap();
/// assert_eq!(link.event().id(), "e1");
/// assert_eq!(link.object().id(), "o1");
/// assert_eq!(link.qualifier(), Some("order"));
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Link<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) key: Key<L>,
    pub(crate) event: Key<E>,
    pub(crate) object: Key<O>,
}

impl<'a> Link<'a> {
    /// Returns the linked event.
    #[inline]
    pub fn event(self) -> Event<'a> {
        Event {
            ocel: self.ocel,
            key: self.event,
        }
    }

    /// Returns the linked object.
    #[inline]
    pub fn object(self) -> Object<'a> {
        Object {
            ocel: self.ocel,
            key: self.object,
        }
    }

    /// Returns the link's qualifier, or `None` if it has none.
    ///
    /// An empty qualifier, `Some("")`, is different from none.
    #[inline]
    pub fn qualifier(self) -> Option<&'a str> {
        self.ocel.store.link_qualifier(self.key)
    }
}

/// An iterator over individual event–object link occurrences.
///
/// [`Event::links`] follows insertion order. [`Object::links`] follows event
/// order and preserves insertion order within each event.
pub struct Links<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) walk: Walk<'a, L, E, O>,
}

impl<'a> Iterator for Links<'a> {
    type Item = Link<'a>;

    #[inline]
    fn next(&mut self) -> Option<Link<'a>> {
        let (key, event, object) = self.walk.next()?;
        Some(Link {
            ocel: self.ocel,
            key,
            event,
            object,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.walk.size_hint()
    }
}

impl ExactSizeIterator for Links<'_> {}
