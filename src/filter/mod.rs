//! Reduce a log to the part that matters.
//!
//! A [`Filter`] is a list of rules. Each rule selects records in the same way
//! as a [`Query`](crate::Query) and keeps or removes them. The module
//! [`expr`](crate::expr) lists all steps and conditions.

//   mod.rs         the rules, and how they are applied
//   shortcuts.rs   short forms of common rules
//   output.rs      hands the rest of the log to the builder
//   error.rs       why a filter has no result
//
// expr/ has the steps that select the records of a rule. engine/sublog.rs
// says what is left.

mod error;
mod output;
mod shortcuts;

use std::path::Path;

pub use error::FilterError;

use crate::engine::{self, Sublog};
use crate::expr::language::{self, Kind};
use crate::expr::origin::Set;
use crate::expr::{EventVar, ObjectVar, Steps};
use crate::{OCEL, OCELBuilder, PlanError};

/// A list of rules that reduce a log to the part that matters.
///
/// A rule selects events, objects, links or relations, and says whether to
/// [keep](Self::keep) or to [remove](Self::remove) them. It has all steps and
/// conditions of a [`Query`](crate::Query), and starts at [`Left::events`] or
/// [`Left::objects`].
///
/// The rules apply one after the other, and each one only sees what the
/// rules before it have left. Their order can therefore matter. Links and
/// relations disappear together with either of their ends. After the last
/// rule, all loose records are removed: events without a link, and objects
/// without a link or a relation. This includes those that were loose from
/// the start.
///
/// The result of [`Self::collect`] or [`Self::write`] is a log of its own.
/// The remaining records keep their IDs, values, histories and order, and
/// all activities, object types and fields stay declared.
///
/// Every method returns a new filter and leaves this one unchanged.
///
/// # Examples
///
/// ```
/// use oceldb::{Filter, OCEL, Timestamp};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("o2", "order")
///     .object("i1", "item")
///     .event("e1", "pay", t(10))
///     .event("e2", "ship", t(20))
///     .event("e3", "cancel", t(30))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .link("e2", "i1", None)
///     .link("e3", "o2", None)
///     .build()?;
///
/// let paid = Filter::new(&ocel)
///     .keep(|log| {
///         let orders = log.objects().with_otype("order");
///         orders.with(|order| order.events().with_activity("pay"))
///     })
///     .collect()?;
/// assert_eq!(paid.objects().len(), 1);
/// // e3 has lost its only order.
/// assert_eq!(paid.events().len(), 2);
/// assert_eq!(paid.event("e2").unwrap().links().len(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
#[must_use = "a filter only runs when it is collected or written"]
pub struct Filter<'a> {
    ocel: &'a OCEL,
    rules: Vec<Rule>,
}

/// What to do with the records that a path leads to.
#[derive(Clone, Debug)]
struct Rule {
    is_kept: bool,
    path: language::Path,
}

/// What the rules before have left of a log, where a rule starts.
///
/// It has the same methods as a [`Query`](crate::Query). Links and relations
/// are reached from there, as in `log.events().links()`.
#[derive(Clone, Copy, Debug)]
pub struct Left(());

impl Set for Left {}

impl Left {
    /// Returns steps that start at all events that are left.
    pub fn events(&self) -> Steps<Self, EventVar> {
        Steps::new(*self, language::Path::new(Kind::Event))
    }

    /// Returns steps that start at all objects that are left.
    pub fn objects(&self) -> Steps<Self, ObjectVar> {
        Steps::new(*self, language::Path::new(Kind::Object))
    }
}

impl<'a> Filter<'a> {
    /// Creates a filter without rules that borrows the log.
    pub fn new(ocel: &'a OCEL) -> Self {
        let rules = Vec::new();
        Self { ocel, rules }
    }

    /// Keeps only the selected records among those of their kind.
    ///
    /// A rule that selects events removes all other events, together with
    /// their links. It removes no object, but those that end up loose
    /// disappear after the last rule. The same holds for the other kinds.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Filter, OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "ship", t(20))
    ///     .event("e3", "count", t(30))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "i1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "i1", None)
    ///     .build()?;
    ///
    /// // Everything that happened to orders.
    /// let orders = Filter::new(&ocel)
    ///     .keep(|log| log.objects().with_otype("order").events())
    ///     .collect()?;
    /// assert!(orders.event("e3").is_none());
    /// // The item stays, because it took part in e2.
    /// assert!(orders.object("i1").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn keep<S>(&self, records: impl FnOnce(&Left) -> Steps<Left, S>) -> Self {
        self.then(true, records)
    }

    /// Removes the selected records.
    ///
    /// A comparison with a missing value is not true, so a record stays if a
    /// condition cannot be decided for it. See [`Self::keep`].
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Filter, OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "print label", t(20))
    ///     .link("e1", "o1", Some("invoice"))
    ///     .link("e1", "i1", Some("scanned"))
    ///     .link("e2", "o1", None)
    ///     .build()?;
    ///
    /// let clean = Filter::new(&ocel)
    ///     .remove(|log| log.events().with_activity("print label"))
    ///     .remove(|log| log.events().links().with_qualifier("scanned"))
    ///     .collect()?;
    /// assert_eq!(clean.events().len(), 1);
    /// assert!(clean.object("i1").is_none());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn remove<S>(&self, records: impl FnOnce(&Left) -> Steps<Left, S>) -> Self {
        self.then(false, records)
    }

    fn then<S>(&self, is_kept: bool, records: impl FnOnce(&Left) -> Steps<Left, S>) -> Self {
        self.rule(is_kept, records(&Left(())).path)
    }

    /// Adds a rule whose path starts at the events or objects that are left.
    #[doc(hidden)]
    pub fn rule(&self, is_kept: bool, path: language::Path) -> Self {
        let mut filter = self.clone();
        filter.rules.push(Rule { is_kept, path });
        filter
    }

    /// Applies the rules and opens the remaining log from a temporary store.
    ///
    /// The store stays alive until the last clone of the returned [`OCEL`]
    /// is dropped. Use [`Self::write`] to keep it.
    ///
    /// # Errors
    ///
    /// Returns [`FilterError::Plan`] if a condition does not fit the log,
    /// whether or not any record is left. [`PlanError`] lists the reasons.
    /// Returns [`FilterError::Build`] if the store cannot be written.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Filter, FilterError, OCEL, PlanError, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("o2", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", None)
    ///     .build()?;
    ///
    /// // Without rules, only the loose order o2 disappears.
    /// let connected = Filter::new(&ocel).collect()?;
    /// assert_eq!(connected.objects().len(), 1);
    ///
    /// let typo = Filter::new(&ocel).keep(|log| log.events().with_activity("pya")).collect();
    /// let unknown = PlanError::UnknownActivity("pya".into());
    /// assert!(matches!(typo, Err(FilterError::Plan(e)) if e == unknown));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn collect(&self) -> Result<OCEL, FilterError> {
        Ok(self.builder()?.build()?)
    }

    /// Applies the rules and writes the remaining log to a new directory.
    ///
    /// The returned log reads from this directory, and [`OCEL::open`] opens
    /// it again. See [`OCELBuilder::write`](crate::OCELBuilder::write) for what the directory has to
    /// be.
    ///
    /// # Errors
    ///
    /// The same as for [`Self::collect`]. An existing `dir` is a
    /// [`FilterError::Build`].
    pub fn write(&self, dir: impl AsRef<Path>) -> Result<OCEL, FilterError> {
        Ok(self.builder()?.write(dir)?)
    }

    fn builder(&self) -> Result<OCELBuilder, PlanError> {
        let store = &*self.ocel.store;
        let mut left = Sublog::whole(store);
        for Rule { is_kept, path } in &self.rules {
            let mut kept = engine::find(path, store, &left)?;
            if !is_kept {
                kept = !kept;
            }
            left = left.within(path.end(), &kept, store);
        }
        Ok(output::builder(store, &left.connected(store)))
    }
}
