//! [`Involvements`], how each activity involves each object type.

/// How the events of one activity involve the objects of one type.
///
/// An activity is called convergent, deficient or divergent for a type if
/// the count of that name is not zero. The counts tell how often that
/// happens, so that rare exceptions can be told apart.
///
/// [`Involvements`] has one for each object type with each activity that
/// involves it. A pair of a [`DFG`](super::DFG) has one as well.
///
/// # Examples
///
/// ```
/// use oceldb::models::Involvements;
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
/// let forklift = Involvements::new(&ocel).get("forklift", "weigh").unwrap();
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

/// How each activity involves each object type.
///
/// Comes from [`Involvements::new`], and is part of a [`DFG`](super::DFG). Like the other models, it names object
/// types and activities but does not hold the log. An activity and a type
/// that no event links have no entry.
///
/// Iterating yields `(object type, activity, involvement)`. Printing shows
/// a table.
///
/// # Examples
///
/// ```
/// use oceldb::models::Involvements;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("i1", "item")
///     .object("i2", "item")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "pay", Timestamp::from_unix_micros(1))
///     .link("e1", "o1", None)
///     .link("e1", "i1", None)
///     .link("e1", "i2", None)
///     .link("e2", "o1", None)
///     .build()?;
///
/// let involvements = Involvements::new(&ocel);
/// assert_eq!(involvements.iter().len(), 3);
/// assert!(involvements.get("item", "place").unwrap().is_convergent());
/// assert_eq!(involvements.get("item", "pay"), None);
///
/// let types: Vec<_> = involvements.of("place").map(|(otype, _)| otype).collect();
/// assert_eq!(types, ["order", "item"]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Involvements {
    /// The names of all object types of the log, in its order.
    otypes: Vec<Box<str>>,
    /// The names of all activities of the log, in its order.
    activities: Vec<Box<str>>,
    /// Sorted by object type and activity.
    rows: Vec<Row>,
}

/// An object type and an activity, as positions in the names.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Row {
    pub(crate) otype: u32,
    pub(crate) activity: u32,
    pub(crate) involvement: Involvement,
}

impl Involvements {
    /// Discovers how each activity of `ocel` involves each object type.
    ///
    /// The same as the [involvements](super::DFG::involvements) of a
    /// [`DirectlyFollowsMiner`](crate::discovery::DirectlyFollowsMiner)
    /// graph, without counting the steps. Use it to
    /// [annotate](super::ProcessTree::annotate) a tree that was not mined
    /// from a graph.
    ///
    /// # Performance
    ///
    /// Reads every link once. The memory needed depends on the links of the
    /// activity that has the most of them.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::models::Involvements;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "place", Timestamp::from_unix_micros(0))
    ///     .event("e2", "remind", Timestamp::from_unix_micros(1))
    ///     .link("e1", "o1", None)
    ///     .build()?;
    ///
    /// let involvements = Involvements::new(&ocel);
    /// assert_eq!(involvements.get("order", "place").unwrap().participations(), 1);
    /// // No reminder has an order.
    /// assert_eq!(involvements.get("order", "remind"), None);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn new(ocel: &crate::OCEL) -> Self {
        crate::discovery::involvement(ocel)
    }

    /// The rows in any order, whose positions are in the names.
    pub(crate) fn from_rows(
        otypes: Vec<Box<str>>,
        activities: Vec<Box<str>>,
        mut rows: Vec<Row>,
    ) -> Self {
        rows.sort_unstable_by_key(|r| (r.otype, r.activity));
        Self {
            otypes,
            activities,
            rows,
        }
    }

    /// Returns each object type with each activity that involves it.
    ///
    /// Sorted by object type, then activity, in the order of
    /// [`OCEL::otypes`](crate::OCEL::otypes) and
    /// [`OCEL::activities`](crate::OCEL::activities).
    pub fn iter(&self) -> InvolvementsIter<'_> {
        InvolvementsIter {
            of: self,
            rows: self.rows.iter(),
        }
    }

    /// Returns how `activity` involves `otype`.
    ///
    /// Returns `None` if no event of the activity has an object of the type,
    /// or if the log has no such activity or type.
    pub fn get(&self, otype: &str, activity: &str) -> Option<Involvement> {
        self.of(activity)
            .find(|(of, _)| *of == otype)
            .map(|(_, involvement)| involvement)
    }

    /// Returns the object types `activity` involves, with how it involves
    /// them, in the order of [`OCEL::otypes`](crate::OCEL::otypes).
    ///
    /// Empty for an unknown activity.
    pub fn of(&self, activity: &str) -> impl Iterator<Item = (&str, Involvement)> + Clone {
        let position = self.activities.iter().position(|a| &**a == activity);
        let rows = self
            .rows
            .iter()
            .filter(move |row| Some(row.activity as usize) == position);
        rows.map(|row| (self.otype(row.otype), row.involvement))
    }

    pub(crate) fn rows(&self) -> &[Row] {
        &self.rows
    }

    pub(crate) fn otype(&self, position: u32) -> &str {
        self.otypes.get(position as usize).map_or("", |name| name)
    }

    pub(crate) fn activity(&self, position: u32) -> &str {
        self.activities
            .get(position as usize)
            .map_or("", |name| name)
    }
}

impl<'a> IntoIterator for &'a Involvements {
    type Item = (&'a str, &'a str, Involvement);
    type IntoIter = InvolvementsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// An iterator over the entries of [`Involvements`], from
/// [`Involvements::iter`].
///
/// Yields `(object type, activity, involvement)` and knows its length.
#[derive(Clone)]
pub struct InvolvementsIter<'a> {
    of: &'a Involvements,
    rows: std::slice::Iter<'a, Row>,
}

impl<'a> Iterator for InvolvementsIter<'a> {
    type Item = (&'a str, &'a str, Involvement);

    fn next(&mut self) -> Option<Self::Item> {
        let row = self.rows.next()?;
        let (otype, activity) = (self.of.otype(row.otype), self.of.activity(row.activity));
        Some((otype, activity, row.involvement))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for InvolvementsIter<'_> {}

impl std::fmt::Debug for InvolvementsIter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InvolvementsIter")
            .field("left", &self.rows.len())
            .finish()
    }
}

impl std::fmt::Debug for Involvements {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Involvements")
            .field("rows", &self.rows.len())
            .finish()
    }
}
