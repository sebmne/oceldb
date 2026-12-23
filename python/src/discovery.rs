//! Process models made from a log.

use std::sync::Arc;
use std::time::Duration;

use oceldb::{discovery, models};
use pyo3::exceptions::PyIndexError;
use pyo3::prelude::*;

use crate::convert::{drawing, html, text};
use crate::ocel::Ocel;
use crate::sequences::sequence;

sequence!(Edges, EdgeIterator, Edge, |of, index, _handle| Edge {
    graph: of.graph.clone(),
    index
});
sequence!(Pairs, PairIterator, Pair, |of, index, _handle| Pair {
    graph: of.graph.clone(),
    index
});

/// Discovers the object-centric directly-follows graph of a log.
///
/// Every object takes a step from each event it takes part in to its next
/// one. The steps of one object type from one activity to another form an
/// ``Edge``. Several links between an event and an object count once, and
/// events with equal timestamps follow each other in the order of
/// ``OCEL.events``.
///
/// Reads every link twice. The memory needed depends on the size of the
/// graph and on the links of the activity that has the most of them.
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

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An ``Edge`` leads from one activity to the next
/// one of the same object, separately for each object type. A ``Pair`` tells
/// how often objects of a type take part in an activity.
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

#[pymethods]
impl Dfg {
    /// The edges, sorted by object type, source and target.
    fn edges(&self) -> Edges {
        let graph = self.0.clone();
        Edges { graph }
    }

    /// Each object type with each activity that involves it.
    fn pairs(&self) -> Pairs {
        let graph = self.0.clone();
        Pairs { graph }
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

/// Edges, sorted by object type, source and target, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct Edges {
    graph: Arc<models::DFG>,
}

impl Edges {
    fn handles(&self) -> PyResult<models::Edges<'_>> {
        Ok(self.graph.edges())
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

/// Pairs, sorted by object type and activity, printed as a table.
#[pyclass(frozen, module = "oceldb")]
#[derive(Clone)]
pub(crate) struct Pairs {
    graph: Arc<models::DFG>,
}

impl Pairs {
    fn handles(&self) -> PyResult<models::Pairs<'_>> {
        Ok(self.graph.pairs())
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

    /// Whether two events of the activity have the same objects of the type,
    /// but not the same objects in total.
    ///
    /// A forklift that weighs one container after the other makes its type
    /// divergent, but not the type of the containers.
    fn is_divergent(&self) -> PyResult<bool> {
        Ok(self.handle()?.is_divergent())
    }

    /// How often an object of the type takes part in an event of the
    /// activity. Several objects in one event count separately.
    fn participations(&self) -> PyResult<u64> {
        Ok(self.handle()?.participations())
    }

    fn __repr__(&self) -> PyResult<String> {
        let pair = self.handle()?;
        let (activity, otype) = (pair.activity(), pair.otype());
        Ok(format!("Pair({activity:?}, {otype:?})"))
    }
}
