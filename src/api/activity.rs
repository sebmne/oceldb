//! [`Activity`], the type of an event, and the iterator [`Activities`].

use crate::store::{ActivityRow, Row, Rows};
use crate::{Events, Field, Fields, OCEL};

/// A declaration shared by all events of one activity.
///
/// The name is unique among activities in this log. A declaration can have
/// fields even when it has no events. Use [`Self::field`] to resolve a
/// field before reading it across [`Self::events`].
///
/// Obtain a handle from [`OCEL::activity`], [`OCEL::activities`] or
/// [`Event::activity`](crate::Event::activity).
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .event_field("pay", "amount", DataType::Float)
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .build()?;
///
/// let pay = ocel.activity("pay").unwrap();
/// assert_eq!(pay.name(), "pay");
/// assert_eq!(pay.events().len(), 1);
/// assert_eq!(pay.field("amount").unwrap().data_type(), DataType::Float);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Activity<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) row: ActivityRow,
}

impl<'a> Activity<'a> {
    /// Returns the zero-based position of this activity in [`OCEL::activities`].
    ///
    /// The positions run from zero to the number of activities, so they can be
    /// places in a list with one entry for each. Use [`Self::name`] for
    /// references across logs, which can declare them in another order.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .event("e1", "place", t(10))
    ///     .event("e2", "pay", t(20))
    ///     .event("e3", "pay", t(30))
    ///     .build()?;
    ///
    /// let mut counts = vec![0; ocel.activities().len()];
    /// for event in ocel.events() {
    ///     counts[event.activity().index()] += 1;
    /// }
    /// assert_eq!(counts, [1, 2]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn index(self) -> usize {
        self.row.index()
    }

    /// Returns the activity's name.
    #[inline]
    pub fn name(self) -> &'a str {
        self.ocel.store.activities.get(self.row)
    }

    /// Returns the events of this activity, in time order.
    ///
    /// Events with equal timestamps are in the order they were added to
    /// the builder. The iterator knows its length without reading the
    /// events.
    #[inline]
    pub fn events(self) -> Events<'a> {
        Events {
            ocel: self.ocel,
            rows: self.ocel.store.events.by_activity.get(self.row).into(),
        }
    }

    /// Returns the fields declared on this activity, in declaration order.
    ///
    /// Every event of the activity has these fields, whether or not it has
    /// a value for them.
    #[inline]
    pub fn fields(self) -> Fields<'a> {
        Fields::of_activity(self.ocel, self.row)
    }

    /// Looks up a field by name within this activity.
    ///
    /// Returns `None` if the field is undeclared. Passing the returned [`Field`]
    /// to [`Event::value`](crate::Event::value) avoids repeating the
    /// name lookup. A declaration from another activity remains distinct
    /// even if its name and data type match.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, OCEL};
    ///
    /// let ocel = OCEL::builder()
    ///     .event_field("pay", "amount", DataType::Float)
    ///     .build()?;
    /// let declaration = ocel.activity("pay").expect("declared by the field");
    /// assert!(declaration.field("amount").is_some());
    /// assert!(declaration.field("unknown").is_none());
    /// assert_eq!(declaration.events().len(), 0);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn field(self, name: &str) -> Option<Field<'a>> {
        // A type has few fields: a scan beats a hash table here.
        self.fields().find(|f| f.name() == name)
    }
}

/// An iterator over activity declarations in order of first mention.
///
/// [`OCEL::activities`] includes declarations with no events.
///
/// The remaining declarations print as a table like [`Events`](crate::Events),
/// with the number of events and the attributes as `(name, type)`. It shows up
/// to 50 rows.
#[derive(Clone)]
pub struct Activities<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) rows: Rows<'a, ActivityRow>,
}

impl<'a> Iterator for Activities<'a> {
    type Item = Activity<'a>;

    #[inline]
    fn next(&mut self) -> Option<Activity<'a>> {
        let row = self.rows.next()?;
        Some(Activity {
            ocel: self.ocel,
            row,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for Activities<'_> {}
