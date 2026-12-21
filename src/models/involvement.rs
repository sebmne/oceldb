//! [`Involvement`], how an activity involves an object type.

/// How the events of one activity involve the objects of one type.
///
/// An activity is called convergent, deficient or divergent for a type if
/// the count of that name is not zero. The counts tell how often that
/// happens, so that rare exceptions can be told apart.
///
/// Each [pair](super::Pair) of a [`DFG`](super::DFG) has one.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::DirectlyFollowsMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// // One forklift weighs two containers, one after the other.
/// let ocel = OCEL::builder()
///     .object("f1", "forklift")
///     .object("c1", "container")
///     .object("c2", "container")
///     .event("e1", "weigh", Timestamp::from_unix_micros(0))
///     .event("e2", "weigh", Timestamp::from_unix_micros(1))
///     .link("e1", "f1", None)
///     .link("e1", "c1", None)
///     .link("e2", "f1", None)
///     .link("e2", "c2", None)
///     .build()?;
///
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let forklift = dfg.pairs().find(|p| p.otype() == "forklift").unwrap().involvement();
/// assert_eq!(forklift.participations(), 2);
/// assert!(!forklift.is_convergent() && !forklift.is_deficient());
/// // Both events have the same forklift but other containers.
/// assert!(forklift.is_divergent());
/// assert_eq!(forklift.divergent_events(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Involvement {
    pub(crate) participations: u64,
    pub(crate) related: u64,
    pub(crate) convergent: u64,
    pub(crate) deficient: u64,
    pub(crate) divergent: u64,
}

impl Involvement {
    /// Returns how often an object of the type takes part in an event of
    /// the activity.
    ///
    /// Several objects in one event count separately, several links
    /// between one event and one object count once.
    pub fn participations(self) -> u64 {
        self.participations
    }

    /// Returns the number of events of the activity with at least one
    /// object of the type.
    pub fn related_events(self) -> u64 {
        self.related
    }

    /// Returns the number of events with several objects of the type.
    ///
    /// The activity is convergent for the type if this is not zero: one
    /// event handles many objects at once, such as an order with several
    /// items.
    pub fn convergent_events(self) -> u64 {
        self.convergent
    }

    /// Returns the number of events of the activity without an object of
    /// the type.
    ///
    /// The activity is deficient for the type if this is not zero: the type
    /// is optional for the activity. Together with
    /// [`related_events`](Self::related_events) this is the number of events
    /// of the activity.
    pub fn deficient_events(self) -> u64 {
        self.deficient
    }

    /// Returns the number of events that make the type divergent for the
    /// activity.
    ///
    /// The type is divergent if two events have the same objects of the
    /// type, but not the same objects in total. This is the smallest number
    /// of events to leave out so that no such two events remain.
    ///
    /// For example, a forklift weighs a different container in each of 100
    /// events. Then 99 events are divergent for the type of the forklift and
    /// none for the type of the containers.
    pub fn divergent_events(self) -> u64 {
        self.divergent
    }

    /// Returns whether some event has several objects of the type.
    pub fn is_convergent(self) -> bool {
        self.convergent > 0
    }

    /// Returns whether some event of the activity has no object of the
    /// type.
    pub fn is_deficient(self) -> bool {
        self.deficient > 0
    }

    /// Returns whether the type is divergent for the activity.
    ///
    /// See [`divergent_events`](Self::divergent_events).
    pub fn is_divergent(self) -> bool {
        self.divergent > 0
    }
}
