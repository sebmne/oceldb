//! Process models made from a log.

use std::sync::Arc;
use std::time::Duration;

use oceldb::{OCEL, discovery};
use pyo3::exceptions::PyIndexError;
use pyo3::prelude::*;

use crate::convert::{html, text};
use crate::ocel::Ocel;
use crate::types::{Activity, OType};

/// A graph and its log, shared with the edges and pairs.
struct Graph {
    ocel: OCEL,
    dfg: discovery::OCDFG,
}

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An ``Edge`` leads from one activity to the next
/// one of the same object, separately for each object type. A ``Pair`` tells
/// how an activity involves an object type.
///
/// Printing a graph shows its edges and its pairs as tables.
#[pyclass(frozen, module = "oceldb", name = "OCDFG")]
pub(crate) struct Ocdfg(Arc<Graph>);

#[pymethods]
impl Ocdfg {
    /// Discovers the graph of a log.
    #[staticmethod]
    fn discover(py: Python<'_>, ocel: &Ocel) -> Self {
        let ocel = ocel.0.clone();
        let dfg = py.detach(|| discovery::OCDFG::discover(&ocel));
        Self(Arc::new(Graph { ocel, dfg }))
    }

    /// The edges, sorted by object type, source and target.
    fn edges(&self) -> Vec<Edge> {
        let edge = |index| Edge {
            graph: self.0.clone(),
            index,
        };
        (0..self.0.dfg.edges().len()).map(edge).collect()
    }

    /// Each object type with each activity that involves it.
    fn pairs(&self) -> Vec<Pair> {
        let pair = |index| Pair {
            graph: self.0.clone(),
            index,
        };
        (0..self.0.dfg.pairs().len()).map(pair).collect()
    }

    /// The graph without the edges that divergence can explain.
    ///
    /// Drops an edge if its object type is divergent for both of its
    /// activities. The pairs stay as they are.
    fn without_divergence(&self) -> Self {
        Self(Arc::new(Graph {
            ocel: self.0.ocel.clone(),
            dfg: self.0.dfg.without_divergence(),
        }))
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        text(py, &self.0.dfg)
    }

    fn _repr_html_(&self) -> String {
        html(&self.0.dfg)
    }
}

/// The steps from one activity to the next, for the objects of one type.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Edge {
    graph: Arc<Graph>,
    index: usize,
}

impl Edge {
    fn handle(&self) -> PyResult<discovery::Edge<'_>> {
        let edge = self.graph.dfg.edges().nth(self.index);
        edge.ok_or_else(|| PyIndexError::new_err("no such edge"))
    }
}

#[pymethods]
impl Edge {
    /// The type of the objects that take these steps.
    fn otype(&self) -> PyResult<OType> {
        Ok(OType::new(&self.graph.ocel, self.handle()?.otype()))
    }

    /// The activity that comes first.
    fn source(&self) -> PyResult<Activity> {
        Ok(Activity::new(&self.graph.ocel, self.handle()?.source()))
    }

    /// The activity that directly follows.
    fn target(&self) -> PyResult<Activity> {
        Ok(Activity::new(&self.graph.ocel, self.handle()?.target()))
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
        let (otype, count) = (edge.otype().name(), edge.count());
        let (source, target) = (edge.source().name(), edge.target().name());
        Ok(format!(
            "Edge({source:?}, {target:?}, otype={otype:?}, count={count})"
        ))
    }
}

/// How the events of one activity involve the objects of one type.
///
/// An activity is convergent, deficient or divergent for a type if the count
/// of that name is not zero.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Pair {
    graph: Arc<Graph>,
    index: usize,
}

impl Pair {
    fn handle(&self) -> PyResult<discovery::Pair<'_>> {
        let pair = self.graph.dfg.pairs().nth(self.index);
        pair.ok_or_else(|| PyIndexError::new_err("no such pair"))
    }
}

#[pymethods]
impl Pair {
    fn otype(&self) -> PyResult<OType> {
        Ok(OType::new(&self.graph.ocel, self.handle()?.otype()))
    }

    fn activity(&self) -> PyResult<Activity> {
        Ok(Activity::new(&self.graph.ocel, self.handle()?.activity()))
    }

    /// How often an object of the type takes part in an event of the activity.
    fn participations(&self) -> PyResult<u64> {
        Ok(self.handle()?.participations())
    }

    /// How many objects of the type have their first event here.
    fn starts(&self) -> PyResult<u64> {
        Ok(self.handle()?.starts())
    }

    /// How many objects of the type have their last event here.
    fn ends(&self) -> PyResult<u64> {
        Ok(self.handle()?.ends())
    }

    /// The events of the activity with an object of the type.
    fn related_events(&self) -> PyResult<u64> {
        Ok(self.handle()?.related_events())
    }

    /// The events with several objects of the type.
    fn convergent_events(&self) -> PyResult<u64> {
        Ok(self.handle()?.convergent_events())
    }

    /// The events of the activity without an object of the type.
    fn deficient_events(&self) -> PyResult<u64> {
        Ok(self.handle()?.deficient_events())
    }

    /// The smallest number of events to leave out so that no two events have
    /// the same objects of the type but different objects in total.
    fn divergent_events(&self) -> PyResult<u64> {
        Ok(self.handle()?.divergent_events())
    }

    fn __repr__(&self) -> PyResult<String> {
        let pair = self.handle()?;
        let (activity, otype) = (pair.activity().name(), pair.otype().name());
        let count = pair.participations();
        Ok(format!(
            "Pair({activity:?}, {otype:?}, participations={count})"
        ))
    }
}
