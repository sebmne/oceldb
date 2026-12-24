//! Reduce a log to the part that matters.

//   mod.rs         the rules, and how they are applied
//   shortcuts.rs   short forms of common rules
//   output.rs      hands the rest of the log to the builder
//   error.rs       why a filter has no result
//
// Conditions come from path/. algebra/sublog.rs says what is left.

mod error;
mod output;
mod shortcuts;

use std::path;

pub use error::FilterError;

use crate::algebra::Sublog;
use crate::engine;
use crate::engine::path::{Kind, Path};
use crate::path::{Condition, EventVar, LinkVar, ObjectVar, RelationVar, Scope, Steps};
use crate::{OCEL, OCELBuilder, PlanError};

/// A list of rules that reduce a log to the part that matters.
///
/// Each rule names the events, objects, links or relations to keep or to
/// remove. Its condition is written as in a [`Query`](crate::Query), see
/// [`Steps::filter`].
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
///     .keep_otypes(["order"])
///     .keep_objects(|order| order.events().with_activity("pay").exists())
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

/// What to do with the records for which a condition is true.
#[derive(Clone, Debug)]
struct Rule {
    action: Action,
    /// Starts at all records of a kind and has a single filter.
    path: Path,
}

#[derive(Clone, Copy, Debug)]
enum Action {
    Keep,
    Remove,
}

impl<'a> Filter<'a> {
    /// Creates a filter without rules that borrows the log.
    pub fn new(ocel: &'a OCEL) -> Self {
        let rules = Vec::new();
        Self { ocel, rules }
    }

    fn then<S>(
        &self,
        action: Action,
        kind: Kind,
        condition: impl FnOnce(&Steps<Scope, S>) -> Condition,
    ) -> Self {
        let path = Steps::new((), Path::new(kind)).filter(condition).path;
        let mut filter = self.clone();
        filter.rules.push(Rule { action, path });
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
    /// let typo = Filter::new(&ocel).keep_activities(["pya"]).collect();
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
    /// it again. See [`OCELBuilder::write`] for what the directory has to
    /// be.
    ///
    /// # Errors
    ///
    /// The same as for [`Self::collect`]. An existing `dir` is a
    /// [`FilterError::Build`].
    pub fn write(&self, dir: impl AsRef<path::Path>) -> Result<OCEL, FilterError> {
        Ok(self.builder()?.write(dir)?)
    }

    fn builder(&self) -> Result<OCELBuilder, PlanError> {
        let log = &*self.ocel.log;
        let mut left = Sublog::whole(log);
        for Rule { action, path } in &self.rules {
            let found = engine::find(path, log, &left)?;
            let kept = match action {
                Action::Keep => found,
                Action::Remove => !found,
            };
            left = match path.start {
                Kind::Event => left.within_events(&kept.cast(), log),
                Kind::Object => left.within_objects(&kept.cast(), log),
                Kind::Link => left.within_links(&kept.cast()),
                Kind::Relation => left.within_relations(&kept.cast()),
            };
        }
        Ok(output::builder(log, &left.connected(log)))
    }
}

macro_rules! rules {
    ($($keep:ident, $remove:ident: $var:ident, $kind:ident, $records:literal, $effect:literal;)+) => {
        impl Filter<'_> {$(
            #[doc = concat!("Keeps only the ", $records, " for which the condition is true.")]
            ///
            #[doc = $effect]
            pub fn $keep(
                &self,
                condition: impl FnOnce(&Steps<Scope, $var>) -> Condition,
            ) -> Self {
                self.then(Action::Keep, Kind::$kind, condition)
            }

            #[doc = concat!("Removes the ", $records, " for which the condition is true.")]
            ///
            /// A comparison with a missing value is not true, so a record stays
            /// if the condition cannot be decided for it.
            #[doc = concat!("See [`Self::", stringify!($keep), "`].")]
            pub fn $remove(
                &self,
                condition: impl FnOnce(&Steps<Scope, $var>) -> Condition,
            ) -> Self {
                self.then(Action::Remove, Kind::$kind, condition)
            }
        )+}
    };
}

rules! {
    keep_events, remove_events: EventVar, Event, "events",
        "The links of the other events are removed with them.";
    keep_objects, remove_objects: ObjectVar, Object, "objects",
        "The links and relations of the other objects are removed with them.";
    keep_links, remove_links: LinkVar, Link, "links",
        "A record that loses its last link stays until all rules are applied.";
    keep_relations, remove_relations: RelationVar, Relation, "relations",
        "An object that loses its last relation stays until all rules are applied.";
}
