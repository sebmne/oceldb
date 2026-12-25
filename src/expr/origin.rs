//! Where a path starts, and so whether it is at one record or at a set.

use super::Scope;

/// The origin of the record that a [`filter`](super::Steps::filter) tests.
///
/// Such steps stand for exactly one record, so a condition can compare its
/// properties. They still do at the `event`, `object`, `source` or `target` of
/// a tested link, relation or pair. All other steps lead to a set, whose origin
/// is a [`Scope`]. A set has no properties, but further steps, filters and a
/// number of records.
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

/// Where a path starts: at the records of a log, or at a tested record.
pub trait Origin: Clone {
    /// The origin after a step, which leads to a set.
    type Next: Set;

    fn next(&self) -> Self::Next;
}

/// The origin of a set of records. Further steps lead to other sets.
pub trait Set: Clone {}

impl<O: Set> Origin for O {
    type Next = Self;

    fn next(&self) -> Self {
        self.clone()
    }
}

impl Set for Scope {}

impl Origin for Tested {
    type Next = Scope;

    fn next(&self) -> Scope {
        self.0.clone()
    }
}
