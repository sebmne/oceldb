//! Process models made from a log.

use std::sync::Arc;
use std::time::Duration;

use oceldb::{discovery, models};
use pyo3::exceptions::PyIndexError;
use pyo3::prelude::*;

use crate::convert::{drawing, html, text};
use crate::ocel::Ocel;

/// Discovers the object-centric directly-follows graph of a log.
///
/// Every object takes a step from each event it takes part in to its next
/// one. The steps of one object type from one activity to another form an
/// ``Edge``. Several links between an event and an object count once, and
/// events with equal timestamps follow each other in the order of
/// ``OCEL.events``.
///
/// Reads every link twice. The memory needed depends on the size of the
/// graph, not on the size of the log.
#[pyclass(frozen, eq, module = "oceldb")]
#[derive(PartialEq)]
pub(crate) struct DirectlyFollowsMiner(discovery::DirectlyFollowsMiner);

#[pymethods]
impl DirectlyFollowsMiner {
    /// A miner with the default options. It has no options yet.
    #[new]
    fn new() -> Self {
        Self(discovery::DirectlyFollowsMiner::new())
    }

    /// The directly-follows graph of ``ocel``.
    fn mine(&self, py: Python<'_>, ocel: &Ocel) -> Dfg {
        let (miner, ocel) = (self.0, ocel.0.clone());
        Dfg(Arc::new(py.detach(|| miner.mine(&ocel))))
    }

    fn __repr__(&self) -> &'static str {
        "DirectlyFollowsMiner()"
    }
}

/// How each activity involves each object type.
///
/// Iterating gives the object type, the activity and the ``Involvement``,
/// sorted by object type and activity in the order of the log. An activity
/// and a type that no event links have no entry.
///
/// ``Involvements(ocel)`` discovers them from a log. That is the same as
/// ``DirectlyFollowsMiner().mine(ocel).involvements()``, without counting
/// the steps. Use it to annotate a tree that was not mined from a graph.
#[pyclass(frozen, eq, module = "oceldb")]
#[derive(PartialEq)]
pub(crate) struct Involvements(pub(crate) Arc<models::Involvements>);

#[pymethods]
impl Involvements {
    #[new]
    fn new(py: Python<'_>, ocel: &Ocel) -> Self {
        let ocel = ocel.0.clone();
        Self(Arc::new(py.detach(|| models::Involvements::new(&ocel))))
    }

    /// How ``activity`` involves ``otype``, or ``None`` if no event of the
    /// activity has an object of the type.
    fn get(&self, otype: &str, activity: &str) -> Option<Involvement> {
        self.0.get(otype, activity).map(Involvement)
    }

    /// The object types ``activity`` involves, with how it involves them.
    fn of(&self, activity: &str) -> Vec<(String, Involvement)> {
        let of = self.0.of(activity);
        of.map(|(otype, of)| (otype.to_owned(), Involvement(of)))
            .collect()
    }

    fn __iter__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rows: Vec<_> = self
            .0
            .iter()
            .map(|(t, a, of)| (t.to_owned(), a.to_owned(), Involvement(of)))
            .collect();
        Ok(rows.into_pyobject(py)?.try_iter()?.into_any().unbind())
    }

    fn __len__(&self) -> usize {
        self.0.iter().len()
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        text(py, &*self.0)
    }

    fn _repr_html_(&self) -> String {
        html(&*self.0)
    }
}

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An ``Edge`` leads from one activity to the next
/// one of the same object, separately for each object type. A ``Pair`` tells
/// how an activity involves an object type.
///
/// It names its object types and activities but does not hold the log.
/// Printing a graph shows its edges and its pairs as tables.
#[pyclass(frozen, eq, module = "oceldb", name = "DFG")]
pub(crate) struct Dfg(Arc<models::DFG>);

impl PartialEq for Dfg {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Dfg {
    pub(crate) fn graph(&self) -> Arc<models::DFG> {
        self.0.clone()
    }
}

#[pymethods]
impl Dfg {
    /// How each activity involves each object type.
    fn involvements(&self) -> Involvements {
        Involvements(Arc::new(self.0.involvements().clone()))
    }

    /// The edges, sorted by object type, source and target.
    fn edges(&self) -> Vec<Edge> {
        let edge = |index| Edge {
            graph: self.0.clone(),
            index,
        };
        (0..self.0.edges().len()).map(edge).collect()
    }

    /// Each object type with each activity that involves it.
    fn pairs(&self) -> Vec<Pair> {
        let pair = |index| Pair {
            graph: self.0.clone(),
            index,
        };
        (0..self.0.pairs().len()).map(pair).collect()
    }

    /// The graph without the edges that divergence can explain.
    ///
    /// Drops an edge if its object type is divergent for both of its
    /// activities: a forklift that weighs one container after the other does
    /// not repeat a step of one case. The pairs stay as they are.
    fn without_divergence(&self) -> Self {
        Self(Arc::new(self.0.without_divergence()))
    }

    /// The graph without edges that are rare for their object type.
    ///
    /// Keeps an edge if its count is at least ``ratio`` times the highest
    /// count of an edge with the same source and object type. The strongest
    /// paths from the start to each activity and on to the end also stay, so
    /// no activity gets lost. ``0`` keeps all edges, ``1`` only the most
    /// frequent ones.
    fn without_rare_edges(&self, ratio: f64) -> Self {
        Self(Arc::new(self.0.without_rare_edges(ratio)))
    }

    /// The graph in the DOT language of Graphviz.
    ///
    /// Activities are boxes. Each object type has a color, its own start
    /// and end, and an edge for each step its objects take. An edge is the
    /// thicker the more often it was taken, and its label says how often.
    fn to_dot(&self) -> String {
        self.0.to_dot()
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        text(py, &*self.0)
    }

    fn _repr_html_(&self, py: Python<'_>) -> String {
        drawing(py, &self.0.to_dot(), &*self.0)
    }
}

/// The steps from one activity to the next, for the objects of one type.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Edge {
    graph: Arc<models::DFG>,
    index: usize,
}

impl Edge {
    fn handle(&self) -> PyResult<models::Edge<'_>> {
        let edge = self.graph.edges().nth(self.index);
        edge.ok_or_else(|| PyIndexError::new_err("no such edge"))
    }
}

#[pymethods]
impl Edge {
    /// The name of the type of the objects that take these steps.
    fn otype(&self) -> PyResult<&str> {
        Ok(self.handle()?.otype())
    }

    /// The name of the activity that comes first.
    fn source(&self) -> PyResult<&str> {
        Ok(self.handle()?.source())
    }

    /// The name of the activity that directly follows.
    fn target(&self) -> PyResult<&str> {
        Ok(self.handle()?.target())
    }

    /// How many steps there are, over all objects.
    fn count(&self) -> PyResult<u64> {
        Ok(self.handle()?.count())
    }

    /// The mean time between the two events.
    fn mean_duration(&self) -> PyResult<Duration> {
        Ok(self.handle()?.mean_duration())
    }

    /// The shortest time between the two events.
    fn min_duration(&self) -> PyResult<Duration> {
        Ok(self.handle()?.min_duration())
    }

    /// The longest time between the two events.
    fn max_duration(&self) -> PyResult<Duration> {
        Ok(self.handle()?.max_duration())
    }

    fn __repr__(&self) -> PyResult<String> {
        let edge = self.handle()?;
        let (otype, count) = (edge.otype(), edge.count());
        let (source, target) = (edge.source(), edge.target());
        Ok(format!(
            "Edge({source:?}, {target:?}, otype={otype:?}, count={count})"
        ))
    }
}

/// An object type with an activity that involves it.
///
/// The steps into the activity and its starts add up to its participations.
/// So do the steps out of it and its ends.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Pair {
    graph: Arc<models::DFG>,
    index: usize,
}

impl Pair {
    fn handle(&self) -> PyResult<models::Pair<'_>> {
        let pair = self.graph.pairs().nth(self.index);
        pair.ok_or_else(|| PyIndexError::new_err("no such pair"))
    }
}

#[pymethods]
impl Pair {
    /// The name of the object type.
    fn otype(&self) -> PyResult<&str> {
        Ok(self.handle()?.otype())
    }

    /// The name of the activity.
    fn activity(&self) -> PyResult<&str> {
        Ok(self.handle()?.activity())
    }

    /// How many objects of the type have their first event here.
    fn starts(&self) -> PyResult<u64> {
        Ok(self.handle()?.starts())
    }

    /// How many objects of the type have their last event here.
    fn ends(&self) -> PyResult<u64> {
        Ok(self.handle()?.ends())
    }

    /// How the events of the activity involve the objects of the type.
    fn involvement(&self) -> PyResult<Involvement> {
        Ok(Involvement(self.handle()?.involvement()))
    }

    fn __repr__(&self) -> PyResult<String> {
        let pair = self.handle()?;
        let (activity, otype) = (pair.activity(), pair.otype());
        Ok(format!("Pair({activity:?}, {otype:?})"))
    }
}

/// How the events of one activity involve the objects of one type.
///
/// An activity is convergent, deficient or divergent for a type if the count
/// of that name is not zero. The counts tell how often that happens, so that
/// rare exceptions can be told apart.
#[pyclass(frozen, eq, hash, module = "oceldb")]
#[derive(PartialEq, Eq, Hash)]
pub(crate) struct Involvement(pub(crate) models::Involvement);

#[pymethods]
impl Involvement {
    /// How often an object of the type takes part in an event of the
    /// activity. Several objects in one event count separately.
    fn participations(&self) -> u64 {
        self.0.participations()
    }

    /// The events of the activity with an object of the type.
    fn related_events(&self) -> u64 {
        self.0.related_events()
    }

    /// The events with several objects of the type.
    fn convergent_events(&self) -> u64 {
        self.0.convergent_events()
    }

    /// The events of the activity without an object of the type.
    fn deficient_events(&self) -> u64 {
        self.0.deficient_events()
    }

    /// The smallest number of events to leave out so that no two events have
    /// the same objects of the type but different objects in total.
    ///
    /// A forklift that weighs a different container in each of 100 events
    /// makes 99 events divergent for the type of the forklift.
    fn divergent_events(&self) -> u64 {
        self.0.divergent_events()
    }

    /// Whether some event has several objects of the type.
    fn is_convergent(&self) -> bool {
        self.0.is_convergent()
    }

    /// Whether some event of the activity has no object of the type.
    fn is_deficient(&self) -> bool {
        self.0.is_deficient()
    }

    /// Whether the type is divergent for the activity.
    fn is_divergent(&self) -> bool {
        self.0.is_divergent()
    }

    fn __repr__(&self) -> String {
        let of = self.0;
        format!(
            "Involvement(participations={}, convergent={}, deficient={}, divergent={})",
            of.participations(),
            of.convergent_events(),
            of.deficient_events(),
            of.divergent_events()
        )
    }
}
