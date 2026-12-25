//! Finds records of a log by following its links and relations.
//!
//! A path in the language of [`expr`](crate::expr) goes through three stages:
//!
//! ```text
//! language  ->  logical plan  ->  physical plan  ->  records
//!            bind             lower             run
//! ```
//!
//! [`answer`] returns the rows that a path leads to in the whole log,
//! together with the records it binds. [`find`] returns the records at its
//! end in a part of the log.

//   logical/     what to find, with every name resolved in a log
//   physical/    how to find it
//   run/         follows the physical plan
//   view.rs      what a path can see of the store
//   records.rs   the records that a path has reached
//   set.rs       subsets of a table
//   sublog.rs    a part of a log
//   tests/       compares it with a simpler engine on random paths
//   error.rs     why a path does not fit a log
//
// The engine only knows the language in expr/language.rs and the store. It
// does not know who asks.

mod error;
mod logical;
mod physical;
mod records;
mod run;
mod set;
mod sublog;
#[cfg(test)]
mod tests;
mod view;

pub use error::PlanError;
pub(crate) use logical::{Column, Part};
pub(crate) use set::Set;
pub(crate) use sublog::Sublog;

use crate::Value;
use crate::expr::language::{End, Kind, Path};
use crate::store::Store;
use logical::Plan;
use physical::Route;
use view::View;

/// The rows that a path leads to. Each one has a record for every part.
pub(crate) struct Answer<'a> {
    pub(crate) parts: Vec<Part<'a>>,
    /// One list for each record of a row.
    records: Vec<Vec<u32>>,
    view: View<'a>,
}

/// The rows at the end of a path, together with its bound records.
pub(crate) fn answer<'a>(path: &'a Path, store: &'a Store) -> Result<Answer<'a>, PlanError> {
    let Plan { chains, parts } = Plan::new(path, store)?;
    let routes = chains
        .into_iter()
        .map(|(from, chain)| (from, Route::from(chain)));
    let routes: Vec<_> = routes.collect();
    let view = View { store, left: None };

    let ((_, first), rest) = routes.split_first().expect("a path has a first part");
    let ends = first.ends(view).to_vec();
    rest.iter()
        .for_each(|(_, route)| route.prepare(ends.len(), view));
    let mut records = vec![Vec::new(); routes.len()];
    run::join(rest, vec![ends], view, &mut records);
    Ok(Answer {
        parts,
        records,
        view,
    })
}

/// The records at the end of a path that only uses this part of the log.
pub(crate) fn find(path: &Path, store: &Store, left: &Sublog) -> Result<Set, PlanError> {
    if path.end() == Kind::Pair {
        let reason = "a rule selects events, objects, links or relations, not pairs";
        return Err(PlanError::Invalid(reason.into()));
    }
    let mut chains = Plan::new(path, store)?.chains;
    let (Some((_, chain)), true) = (chains.pop(), chains.is_empty()) else {
        unreachable!("a path in a part of the log binds no records")
    };
    let route = Route::from(chain);
    let view = View {
        store,
        left: Some(left),
    };
    let ends = route.ends(view);
    Ok(ends.into_set(view.count(route.end)))
}

impl<'a> Answer<'a> {
    /// The record of every row for this part.
    pub(crate) fn records(&self, part: usize) -> &[u32] {
        &self.records[self.parts[part].chain]
    }

    /// The object, the source and the target of every row for a part that
    /// consists of pairs.
    pub(crate) fn pairs(&self, part: usize) -> [(Kind, Vec<u32>); 3] {
        let end = |end: End| {
            let ends = self.view.ends(end);
            let links = self.records(part).iter();
            links.map(|&link| ends[link as usize]).collect()
        };
        let targets = self.records[self.parts[part].chain + 1].clone();
        [
            (Kind::Object, end(End::Object)),
            (Kind::Event, end(End::Event)),
            (Kind::Event, targets),
        ]
    }

    /// The value of every row for an attribute that was added to this part.
    pub(crate) fn values(
        &self,
        part: usize,
        column: &Column<'a>,
    ) -> impl Iterator<Item = Option<Value<'a>>> {
        // It can depend on the time of an earlier record.
        let records = &self.records[..=self.parts[part].chain];
        let mut env = Vec::new();
        (0..self.records(part).len()).map(move |row| {
            env.clear();
            env.extend(records.iter().map(|records| records[row]));
            run::read(&column.value, &env, self.view)
        })
    }
}
