//! Process trees.

use std::sync::Arc;

use oceldb::discovery;
use oceldb::models::{self, Kind, Operator};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::convert::{drawing, text};
use crate::discovery::{Involvement, Involvements};
use crate::ocel::Ocel;

/// Discovers a process tree from a log with the Inductive Miner (IMd).
///
/// Mines the directly-follows graph of the log without the edges that
/// divergence explains. The edges, starts and ends of all object types form
/// one graph, which is split following Leemans' thesis. Where no cut fits,
/// the tree allows every order of what is left. Every activity that some
/// object takes part in is in exactly one leaf, and the leaves have the
/// involvements of the log.
///
/// To leave out rare behaviour, set a noise threshold.
#[pyclass(frozen, eq, module = "oceldb")]
#[derive(PartialEq)]
pub(crate) struct InductiveMiner(discovery::InductiveMiner);

#[pymethods]
impl InductiveMiner {
    /// A miner with the default options: it keeps all behaviour.
    #[new]
    fn new() -> Self {
        Self(discovery::InductiveMiner::new())
    }

    /// Sets how rare an edge may be before the miner leaves it out.
    ///
    /// The miner keeps an edge of the graph if it was taken at least
    /// ``ratio`` times as often as the most frequent edge with the same
    /// source and object type. ``0`` keeps all edges, ``1`` only the most
    /// frequent ones. No activity gets lost.
    fn noise_threshold(&self, ratio: f64) -> Self {
        Self(self.0.noise_threshold(ratio))
    }

    /// The process tree of ``ocel``.
    fn mine(&self, py: Python<'_>, ocel: &Ocel) -> ProcessTree {
        let (miner, ocel) = (self.0, ocel.0.clone());
        ProcessTree::new(py.detach(|| miner.mine(&ocel)))
    }

    fn __repr__(&self) -> String {
        match self.0.noise() {
            0.0 => "InductiveMiner()".to_owned(),
            ratio => format!("InductiveMiner().noise_threshold({ratio})"),
        }
    }
}

/// A process tree: activities combined by operators.
///
/// Every tree is in a normal form: an operator has at least two children, a
/// loop exactly two, nested operators of the same kind are one, and the
/// children of a choice and of concurrency are sorted, and a choice has at
/// most one ``τ``. ``==`` thus compares models, not their spelling.
///
/// Printing a tree shows it as ``→(place, ×(pay, τ))``, and in Jupyter as a
/// drawing if Graphviz is installed.
#[pyclass(frozen, eq, hash, module = "oceldb")]
#[derive(PartialEq, Eq, Hash)]
pub(crate) struct ProcessTree(Arc<models::ProcessTree>);

impl ProcessTree {
    fn new(tree: models::ProcessTree) -> Self {
        Self(Arc::new(tree))
    }

    fn operator(operator: Operator, children: Vec<PyRef<'_, Self>>) -> PyResult<Self> {
        let children = children.iter().map(|child| (*child.0).clone()).collect();
        let tree = models::ProcessTree::operator(operator, children);
        tree.map(Self::new)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

#[pymethods]
impl ProcessTree {
    /// A leaf that executes an activity.
    #[staticmethod]
    fn activity(name: &str) -> Self {
        Self::new(models::ProcessTree::activity(name))
    }

    /// A silent leaf that executes nothing.
    #[staticmethod]
    fn tau() -> Self {
        Self::new(models::ProcessTree::tau())
    }

    /// The children one after the other. Raises ``ValueError`` for fewer
    /// than two.
    #[staticmethod]
    fn sequence(children: Vec<PyRef<'_, Self>>) -> PyResult<Self> {
        Self::operator(Operator::Sequence, children)
    }

    /// Exactly one of the children. Raises ``ValueError`` for fewer than two.
    #[staticmethod]
    fn choice(children: Vec<PyRef<'_, Self>>) -> PyResult<Self> {
        Self::operator(Operator::Choice, children)
    }

    /// All children, in any interleaving. Raises ``ValueError`` for fewer
    /// than two.
    #[staticmethod]
    fn concurrency(children: Vec<PyRef<'_, Self>>) -> PyResult<Self> {
        Self::operator(Operator::Concurrency, children)
    }

    /// The body, then any number of times ``redo`` and the body again.
    #[staticmethod]
    fn looping(body: PyRef<'_, Self>, redo: PyRef<'_, Self>) -> PyResult<Self> {
        Self::operator(Operator::Loop, vec![body, redo])
    }

    /// ``"sequence"``, ``"choice"``, ``"concurrency"``, ``"loop"``,
    /// ``"activity"`` or ``"tau"``.
    fn kind(&self) -> &'static str {
        match self.0.kind() {
            Kind::Sequence(_) => "sequence",
            Kind::Choice(_) => "choice",
            Kind::Concurrency(_) => "concurrency",
            Kind::Loop { .. } => "loop",
            Kind::Activity(_) => "activity",
            _ => "tau",
        }
    }

    /// The children of an operator, the body and the redo part of a loop,
    /// and none for a leaf.
    fn children(&self) -> Vec<Self> {
        let children = match self.0.kind() {
            Kind::Sequence(c) | Kind::Choice(c) | Kind::Concurrency(c) => c.to_vec(),
            Kind::Loop { body, redo } => vec![body.clone(), redo.clone()],
            _ => Vec::new(),
        };
        children.into_iter().map(Self::new).collect()
    }

    /// The leaf with an activity, otherwise ``None``.
    fn leaf(&self) -> Option<Leaf> {
        match self.0.kind() {
            Kind::Activity(leaf) => Some(Leaf(leaf.clone())),
            _ => None,
        }
    }

    /// The tree in the notation ``→(place, ×(pay, τ))``.
    fn notation(&self) -> String {
        self.0.notation()
    }

    /// The tree whose leaves have the object types their activity involves,
    /// with how it involves them.
    fn annotate(&self, involvements: &Involvements) -> Self {
        Self::new(self.0.annotate(&involvements.0))
    }

    /// The tree in the DOT language of Graphviz.
    ///
    /// Operators are circles with their symbol, activities are boxes and
    /// ``τ`` is a dashed box. The edge to the redo part of a loop is dashed.
    /// An annotated leaf lists its object types in their colors, with how
    /// the activity involves them.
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

/// A leaf that executes an activity.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Leaf(models::Leaf);

#[pymethods]
impl Leaf {
    /// The name of the activity.
    fn activity(&self) -> &str {
        self.0.activity()
    }

    /// The object types the activity involves, sorted by name, with how it
    /// involves them. Empty unless the tree is annotated.
    fn types(&self) -> Vec<(&str, Involvement)> {
        self.0.types().map(|(t, of)| (t, Involvement(of))).collect()
    }

    fn __repr__(&self) -> String {
        format!("Leaf({:?})", self.0.activity())
    }
}
