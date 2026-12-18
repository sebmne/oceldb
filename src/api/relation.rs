//! [`Relation`], an object–object relation (O2O), the iterator
//! [`Relations`] and [`Direction`].

use crate::store::{Key, O, R, Walk};
use crate::{OCEL, Object};

/// Selects which endpoint of a relation must match the queried object.
///
/// [`Object::relations`] preserves each relation's recorded orientation.
/// A self-loop appears once in each direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Relations whose source is the object.
    Outgoing,
    /// Relations whose target is the object.
    Incoming,
}

/// One directed object–object relation (O2O).
///
/// [`Self::source`] and [`Self::target`] retain their recorded roles even
/// when visiting [incoming](Direction::Incoming) relations. Reading either
/// endpoint uses the keys already held by the handle.
///
/// Each call to [`OCELBuilder::relation`](crate::OCELBuilder::relation)
/// creates a distinct occurrence, including repeated pairs and self-loops.
///
/// # Examples
///
/// ```
/// use oceldb::{Direction, OCEL};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("i1", "item")
///     .relation("o1", "i1", Some("contains"))
///     .build()?;
///
/// let i1 = ocel.object("i1").unwrap();
/// let r = i1.relations(Direction::Incoming).next().unwrap();
/// assert_eq!(r.source().id(), "o1");
/// assert_eq!(r.target().id(), "i1");
/// assert_eq!(r.qualifier(), Some("contains"));
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Relation<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) key: Key<R>,
    pub(crate) source: Key<O>,
    pub(crate) target: Key<O>,
}

impl<'a> Relation<'a> {
    /// Returns the object the relation starts at.
    #[inline]
    pub fn source(self) -> Object<'a> {
        Object {
            ocel: self.ocel,
            key: self.source,
        }
    }

    /// Returns the object the relation points to.
    #[inline]
    pub fn target(self) -> Object<'a> {
        Object {
            ocel: self.ocel,
            key: self.target,
        }
    }

    /// Returns the relation's qualifier, or `None` if it has none.
    ///
    /// An empty qualifier, `Some("")`, is different from none.
    #[inline]
    pub fn qualifier(self) -> Option<&'a str> {
        self.ocel.store.relation_qualifier(self.key)
    }
}

/// An iterator over the relations selected by [`Object::relations`].
///
/// Outgoing relations follow insertion order for the source. Incoming
/// relations follow source order, then insertion order at that source.
pub struct Relations<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) walk: Walk<'a, R, O, O>,
}

impl<'a> Iterator for Relations<'a> {
    type Item = Relation<'a>;

    #[inline]
    fn next(&mut self) -> Option<Relation<'a>> {
        let (key, source, target) = self.walk.next()?;
        Some(Relation {
            ocel: self.ocel,
            key,
            source,
            target,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.walk.size_hint()
    }
}

impl ExactSizeIterator for Relations<'_> {}
