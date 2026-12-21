//! Process trees.

use std::sync::Arc as Shared;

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
/// divergence explains, following Leemans' thesis. Each object type counts
/// only where it takes part: a part may be skipped only if objects of a
/// type that takes part in it go past it. Resource types, such as
/// forklifts, do not shape the tree. Where no cut fits, the tree allows
/// every order of what is left. Every activity that some object takes part
/// in is in exactly one leaf, and the leaves have the involvements of all
/// types.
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
    /// As in the Inductive Miner – infrequent, the miner first looks for a
    /// cut in each part of the graph. Only if there is none, it leaves out,
    /// for each object type on its own, the starts rarer than ``ratio``
    /// times the most frequent start, and from each activity the edges and
    /// the end rarer than ``ratio`` times the most frequent of them, and
    /// looks again. A single activity that each type does about once
    /// becomes the activity alone. ``0`` keeps all behaviour.
    fn noise_threshold(&self, ratio: f64) -> Self {
        Self(self.0.clone().noise_threshold(ratio))
    }

    /// The noise threshold, ``0`` unless set.
    fn noise(&self) -> f64 {
        self.0.noise()
    }

    /// Sets how divergent a type must be to count as a resource.
    ///
    /// A type is a resource if at least ``ratio`` of the events it takes
    /// part in are divergent for it. Resources do not shape the tree, but
    /// stay in the involvements of its leaves. The default is ``0.9``; it
    /// is ignored if the resources are set.
    fn divergence_threshold(&self, ratio: f64) -> Self {
        Self(self.0.clone().divergence_threshold(ratio))
    }

    /// The divergence threshold, ``0.9`` unless set.
    fn divergence(&self) -> f64 {
        self.0.divergence()
    }

    /// Sets the resource types instead of finding them by their divergence.
    fn resources(&self, types: Vec<String>) -> Self {
        Self(self.0.clone().resources(types))
    }

    /// The resource types, sorted, if set.
    fn resource_types(&self) -> Option<Vec<String>> {
        let types = self.0.resource_types()?;
        Some(types.iter().map(|t| t.to_string()).collect())
    }

    /// The process tree of ``ocel``.
    fn mine(&self, py: Python<'_>, ocel: &Ocel) -> ProcessTree {
        let (miner, ocel) = (self.0.clone(), ocel.0.clone());
        ProcessTree::new(py.detach(|| miner.mine(&ocel)))
    }

    fn __repr__(&self) -> String {
        let mut text = "InductiveMiner()".to_owned();
        if self.0.noise() != 0.0 {
            text += &format!(".noise_threshold({})", self.0.noise());
        }
        if self.0.divergence() != discovery::InductiveMiner::new().divergence() {
            text += &format!(".divergence_threshold({})", self.0.divergence());
        }
        if let Some(types) = self.0.resource_types() {
            let types: Vec<String> = types.iter().map(|t| format!("{t:?}")).collect();
            text += &format!(".resources([{}])", types.join(", "));
        }
        text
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
pub(crate) struct ProcessTree(Shared<models::ProcessTree>);

impl ProcessTree {
    fn new(tree: models::ProcessTree) -> Self {
        Self(Shared::new(tree))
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

    /// A silent leaf that executes nothing, without object types.
    #[staticmethod]
    fn tau() -> Self {
        Self::new(models::ProcessTree::tau())
    }

    /// A silent leaf that objects of ``types`` may take, such as to skip a
    /// part of the tree.
    #[staticmethod]
    fn skip(types: Vec<String>) -> Self {
        Self::new(models::ProcessTree::skip(types))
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

    /// ``"sequence"``, ``"choice"``, ``"concurrency"``, ``"loop"`` or
    /// ``"leaf"``.
    fn kind(&self) -> &'static str {
        match self.0.kind() {
            Kind::Sequence(_) => "sequence",
            Kind::Choice(_) => "choice",
            Kind::Concurrency(_) => "concurrency",
            Kind::Loop { .. } => "loop",
            _ => "leaf",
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

    /// The leaf, an activity or ``τ``, or ``None`` for an operator.
    fn leaf(&self) -> Option<Leaf> {
        match self.0.kind() {
            Kind::Leaf(leaf) => Some(Leaf(leaf.clone())),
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

/// A leaf of a process tree: an activity, or ``τ``, which executes nothing.
#[pyclass(frozen, module = "oceldb")]
pub(crate) struct Leaf(models::Leaf);

#[pymethods]
impl Leaf {
    /// The name of the activity, or ``None`` for ``τ``.
    fn activity(&self) -> Option<&str> {
        self.0.activity()
    }

    /// Whether the leaf is ``τ``, which executes nothing.
    fn is_silent(&self) -> bool {
        self.0.is_silent()
    }

    /// The object types the activity involves, sorted by name, with how it
    /// involves them. Empty unless the tree is annotated.
    fn types(&self) -> Vec<(&str, Involvement)> {
        self.0.types().map(|(t, of)| (t, Involvement(of))).collect()
    }

    /// How the activity takes objects of ``otype``, or ``None`` if it does
    /// not involve the type or the tree is not annotated.
    fn arc(&self, otype: &str) -> Option<Arc> {
        self.0.arc(otype).map(Arc)
    }

    fn __repr__(&self) -> String {
        match self.0.activity() {
            Some(activity) => format!("Leaf({activity:?})"),
            None => "Leaf(τ)".to_owned(),
        }
    }
}

/// How an activity takes the objects of a type, as an arc of an
/// object-centric Petri net.
///
/// An arc is variable if an event of the activity may take several objects
/// of the type, and optional if an event may take none. ``annotate`` counts
/// a single such event; the inductive miner leaves out rare ones with its
/// noise threshold.
#[pyclass(frozen, eq, hash, module = "oceldb")]
#[derive(PartialEq, Eq, Hash)]
pub(crate) struct Arc(models::Arc);

#[pymethods]
impl Arc {
    /// Whether an event may take several objects of the type.
    fn is_variable(&self) -> bool {
        self.0.is_variable()
    }

    /// Whether an event may take no object of the type.
    fn is_optional(&self) -> bool {
        self.0.is_optional()
    }

    fn __repr__(&self) -> String {
        let yes = |b: bool| if b { "True" } else { "False" };
        format!(
            "Arc(variable={}, optional={})",
            yes(self.0.is_variable()),
            yes(self.0.is_optional())
        )
    }
}
