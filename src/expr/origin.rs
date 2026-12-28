//! Where a path starts, and so whether it is at one record or at a set.

use super::Scope;

/// The origin of the record that a [`filter`](super::Steps::filter) tests.
///
/// Such steps stand for exactly one record, so a condition can compare its
/// properties. They still do at the `event`, `object`, `source` or `target` of
/// a tested link, relation or pair. The trace of a tested object leads to
/// [`AtMostOne`] event. All other steps lead to a set, whose origin is a
/// [`Scope`]. A set has no properties, but further steps, filters and a number
/// of records.
///
/// ```
/// use oceldb::{OCEL, Query};
///
/// # let ocel = OCEL::builder().otype("order").build()?;
/// let links = Query::new(&ocel).events().links();
/// links.filter(|l| l.object().otype().eq("order")).collect()?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// An event can have several objects, so this does not compile:
///
/// ```compile_fail,E0599
/// use oceldb::{OCEL, Query};
///
/// # let ocel = OCEL::builder().otype("order").build()?;
/// let events = Query::new(&ocel).events();
/// events.filter(|e| e.objects().otype().eq("order")).collect()?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// The steps of a set do not fit a tested link either, as it has one object:
///
/// ```compile_fail,E0599
/// use oceldb::{OCEL, Query};
///
/// # let ocel = OCEL::builder().otype("order").build()?;
/// let links = Query::new(&ocel).events().links();
/// links.filter(|l| l.objects().exists()).collect()?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct Tested(pub(crate) Scope);

/// The origin of a step that leads from a [`Tested`] record to one other, if
/// there is one.
///
/// This is the [`first`](super::Traces::first), [`last`](super::Traces::last) or
/// [`nth`](super::Traces::nth) event in the trace of a tested object. A
/// condition can compare its properties, as those of a tested event. If the
/// trace has no such event, a comparison is neither true nor false. Whether
/// there is one is a condition as well, as for a set.
///
/// ```
/// use oceldb::{OCEL, Query, Timestamp};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("o2", "order")
///     .object("o3", "order")
///     .event("e1", "place", t(10))
///     .event("e2", "pay", t(20))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .link("e1", "o2", None)
///     .build()?;
///
/// let orders = Query::new(&ocel).objects();
/// let paid = orders.filter(|o| o.trace().last().activity().eq("pay"));
/// assert_eq!(paid.collect()?.num_rows(), 1);
/// // The order without events has no last activity that could differ.
/// let open = orders.filter(|o| !o.trace().last().activity().eq("pay"));
/// assert_eq!(open.collect()?.num_rows(), 1);
/// let unused = orders.filter(|o| !o.trace().last().exists());
/// assert_eq!(unused.collect()?.num_rows(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct AtMostOne(pub(crate) Scope);

/// Where a path starts: at the records of a log, or at a tested record.
pub trait Origin: Clone {
    /// The origin after a step, which leads to a set.
    type Next: Set;

    /// The origin after a step from each record to at most one other.
    type One: Origin;

    fn next(&self) -> Self::Next;

    fn one(&self) -> Self::One;
}

/// The origin of a set of records. Further steps lead to other sets.
pub trait Set: Clone {}

/// The origin of a single record, whose properties a condition can compare.
pub trait Single: Origin<Next = Scope> {}

/// The origin of records that a condition can count.
pub trait Counted: Origin<Next = Scope> {}

impl<O: Set> Origin for O {
    type Next = Self;
    type One = Self;

    fn next(&self) -> Self {
        self.clone()
    }

    fn one(&self) -> Self {
        self.clone()
    }
}

impl Set for Scope {}
impl Counted for Scope {}

impl Origin for Tested {
    type Next = Scope;
    type One = AtMostOne;

    fn next(&self) -> Scope {
        self.0.clone()
    }

    fn one(&self) -> AtMostOne {
        AtMostOne(self.0.clone())
    }
}

impl Single for Tested {}

impl Origin for AtMostOne {
    type Next = Scope;
    type One = Self;

    fn next(&self) -> Scope {
        self.0.clone()
    }

    fn one(&self) -> Self {
        self.clone()
    }
}

impl Single for AtMostOne {}
impl Counted for AtMostOne {}
