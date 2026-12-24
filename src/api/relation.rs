//! [`Relation`], an object–object relation (O2O), the iterator
//! [`Relations`] and [`Direction`].

use crate::store::{ObjectRow, Pairs, RelationRow};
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
    pub(crate) row: RelationRow,
    pub(crate) source: ObjectRow,
}

impl<'a> Relation<'a> {
    /// Returns the object the relation starts at.
    #[inline]
    pub fn source(self) -> Object<'a> {
        Object {
            ocel: self.ocel,
            row: self.source,
        }
    }

    /// Returns the object the relation points to.
    #[inline]
    pub fn target(self) -> Object<'a> {
        Object {
            ocel: self.ocel,
            row: self.ocel.store.relations.target.get(self.row),
        }
    }

    /// Returns the relation's qualifier, or `None` if it has none.
    ///
    /// An empty qualifier, `Some("")`, is different from none.
    #[inline]
    pub fn qualifier(self) -> Option<&'a str> {
        let store = &self.ocel.store;
        let qualifier = store.relations.qualifier.get(self.row);
        qualifier.map(|q| store.qualifiers.get(q))
    }
}

/// An iterator over the relations selected by [`Object::relations`].
///
/// Outgoing relations follow insertion order for the source. Incoming
/// relations follow source order, then insertion order at that source.
pub struct Relations<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) relations: Pairs<'a, RelationRow, ObjectRow>,
}

impl<'a> Iterator for Relations<'a> {
    type Item = Relation<'a>;

    #[inline]
    fn next(&mut self) -> Option<Relation<'a>> {
        let (row, source) = self.relations.next()?;
        let ocel = self.ocel;
        Some(Relation { ocel, row, source })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.relations.size_hint()
    }
}

impl ExactSizeIterator for Relations<'_> {}
