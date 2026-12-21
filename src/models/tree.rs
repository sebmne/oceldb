//! [`ProcessTree`], a block-structured process model.

use std::error::Error;
use std::fmt::{self, Display, Formatter};

use rapidhash::RapidHashMap;

use super::{Involvement, Involvements};

/// A process tree: activities combined by operators.
///
/// Every tree is in a normal form, so `==` compares models and not their
/// spelling:
///
/// - An operator has at least two children, a loop exactly two.
/// - An operator does not have a child with the same operator, except for
///   loops: `→(a, →(b, c))` is `→(a, b, c)`.
/// - The children of `×` and `∧` are sorted, as their order means nothing.
/// - `×` has at most one `τ`, and `×(τ, τ)` is `τ`.
///
/// An activity may occur in several leaves. A leaf has the object types of
/// its activity once the tree is [annotated](Self::annotate). A silent leaf,
/// `τ`, has the object types that may take it, which the notation does not
/// show.
///
/// A tree is a recursive value. One that is tens of thousands of levels
/// deep can exhaust the stack when it is compared, annotated, written or
/// dropped. A tree from [`InductiveMiner`](crate::discovery::InductiveMiner)
/// is at most about twice as deep as there are activities.
///
/// Printing a tree shows it as `→(place, ×(pay, τ))`, and the object types
/// of its leaves as a table.
///
/// # Examples
///
/// ```
/// use oceldb::models::{Kind, ProcessTree as T};
///
/// let tree = T::sequence([
///     T::activity("place"),
///     T::sequence([T::choice([T::activity("pay"), T::tau()]), T::activity("ship")]),
/// ]);
/// assert_eq!(tree.notation(), "→(place, ×(pay, τ), ship)");
/// assert_eq!(tree, T::sequence([
///     T::activity("place"),
///     T::choice([T::tau(), T::activity("pay")]),
///     T::activity("ship"),
/// ]));
///
/// let Kind::Sequence(children) = tree.kind() else { unreachable!() };
/// assert_eq!(children.len(), 3);
/// ```
///
/// An operator with fewer than two children does not compile:
///
/// ```compile_fail
/// use oceldb::models::ProcessTree as T;
///
/// let tree = T::sequence([T::activity("pay")]);
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcessTree(Node);

/// The tree behind [`ProcessTree`], which keeps it in normal form. Leaves
/// sort first, by name, and `τ` after the activities.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Node {
    Leaf(Leaf),
    Operator(Operator, Vec<ProcessTree>),
}

/// What a [`ProcessTree`] is: an operator with its children, or a leaf.
///
/// Returned by [`ProcessTree::kind`]. Matching on it is how to walk a tree.
/// New kinds may be added, so a `match` needs a wildcard arm.
///
/// # Examples
///
/// ```
/// use oceldb::models::{Kind, ProcessTree as T};
///
/// /// The number of silent leaves.
/// fn taus(tree: &T) -> usize {
///     match tree.kind() {
///         Kind::Leaf(leaf) => usize::from(leaf.is_silent()),
///         Kind::Sequence(children) | Kind::Choice(children) | Kind::Concurrency(children) => {
///             children.iter().map(taus).sum()
///         }
///         Kind::Loop { body, redo } => taus(body) + taus(redo),
///         _ => 0,
///     }
/// }
///
/// let tree = T::looping(T::choice([T::activity("a"), T::tau()]), T::tau());
/// assert_eq!(taus(&tree), 2);
/// ```
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Kind<'a> {
    /// `→`: the children one after the other.
    Sequence(&'a [ProcessTree]),
    /// `×`: exactly one of the children.
    Choice(&'a [ProcessTree]),
    /// `∧`: all children, in any interleaving.
    Concurrency(&'a [ProcessTree]),
    /// `↺`: the body, then any number of times the redo part and the body.
    Loop {
        /// The part that is always executed.
        body: &'a ProcessTree,
        /// The part between two executions of the body.
        redo: &'a ProcessTree,
    },
    /// A leaf: an activity, or `τ`, which executes nothing.
    Leaf(&'a Leaf),
}

/// A leaf of a [`ProcessTree`]: an activity, or `τ`, which executes
/// nothing.
///
/// Obtained from [`ProcessTree::leaves`] or [`Kind::Leaf`]. After
/// [`ProcessTree::annotate`], a leaf knows how its activity involves each
/// object type. A `τ` has the object types that may take it, such as the
/// types that may skip a part of the tree.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::InductiveMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("i1", "item")
///     .object("i2", "item")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .link("e1", "o1", None)
///     .link("e1", "i1", None)
///     .link("e1", "i2", None)
///     .build()?;
///
/// let tree = InductiveMiner::new().mine(&ocel);
/// let leaf = tree.leaves().next().unwrap();
/// assert_eq!(leaf.activity(), Some("place"));
/// let types: Vec<_> = leaf.types().map(|(otype, of)| (otype, of.is_convergent())).collect();
/// assert_eq!(types, [("item", true), ("order", false)]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Leaf {
    /// `None` for `τ`.
    activity: Option<Box<str>>,
    /// Sorted by name.
    types: Vec<Involved>,
}

/// Activities sort by name, `τ` after them.
impl Ord for Leaf {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let key = |leaf: &Self| (leaf.activity.is_none(), leaf.activity.clone());
        key(self)
            .cmp(&key(other))
            .then_with(|| self.types.cmp(&other.types))
    }
}

impl PartialOrd for Leaf {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Leaf {
    /// Returns the name of the activity, or `None` for `τ`.
    pub fn activity(&self) -> Option<&str> {
        self.activity.as_deref()
    }

    /// Returns whether the leaf is `τ`, which executes nothing.
    pub fn is_silent(&self) -> bool {
        self.activity.is_none()
    }

    /// Returns the object types the activity involves, sorted by name, with
    /// how it involves them. Empty unless the tree is
    /// [annotated](ProcessTree::annotate). For `τ`, the types that may take
    /// it, with no events.
    pub fn types(&self) -> impl ExactSizeIterator<Item = (&str, Involvement)> + Clone {
        self.types
            .iter()
            .map(|(otype, involvement, _)| (&**otype, *involvement))
    }

    /// Returns how the activity takes objects of `otype`, or `None` if it
    /// does not involve the type or the tree is not annotated. A `τ` takes
    /// one object of each of its types.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::InductiveMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // An order is placed with two items.
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .object("i2", "item")
    ///     .event("e1", "place", Timestamp::from_unix_micros(0))
    ///     .link("e1", "o1", None)
    ///     .link("e1", "i1", None)
    ///     .link("e1", "i2", None)
    ///     .build()?;
    ///
    /// let tree = InductiveMiner::new().mine(&ocel);
    /// let leaf = tree.leaves().next().unwrap();
    /// assert!(leaf.arc("item").is_some_and(|arc| arc.is_variable()));
    /// assert!(leaf.arc("order").is_some_and(|arc| !arc.is_variable()));
    /// assert_eq!(leaf.arc("truck"), None);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn arc(&self, otype: &str) -> Option<Arc> {
        let found = self.types.binary_search_by_key(&otype, |(t, _, _)| &**t);
        found.ok().map(|i| self.types[i].2)
    }
}

/// An object type of a leaf, how the activity involves it and its arc.
type Involved = (Box<str>, Involvement, Arc);

/// How an activity takes the objects of a type, as an arc of an
/// object-centric Petri net.
///
/// An arc is variable if an event of the activity may take several
/// objects of the type, and optional if an event may take none.
/// [`ProcessTree::annotate`] counts a single such event;
/// [`InductiveMiner`](crate::discovery::InductiveMiner) leaves out rare ones
/// with its noise threshold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Arc {
    variable: bool,
    optional: bool,
}

impl Arc {
    /// The arc for `involvement`: variable if at least `ratio` of the
    /// events have several objects of the type, optional if at least
    /// `ratio` have none. A single event is enough in any case.
    pub(crate) fn of(involvement: Involvement, ratio: f64) -> Self {
        let related = involvement.related_events();
        let (several, none) = (
            involvement.convergent_events(),
            involvement.deficient_events(),
        );
        let events = (related + none) as f64;
        let often = |n: u64| n > 0 && n as f64 >= ratio * events;
        Self {
            variable: often(several),
            optional: often(none),
        }
    }

    /// Returns whether an event may take several objects of the type.
    pub fn is_variable(self) -> bool {
        self.variable
    }

    /// Returns whether an event may take no object of the type.
    pub fn is_optional(self) -> bool {
        self.optional
    }
}

/// An operator of a [`ProcessTree`].
///
/// Used with [`ProcessTree::operator`] to build a tree whose number of
/// children is only known at run time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Operator {
    /// `→`: the children one after the other.
    Sequence,
    /// `×`: exactly one of the children.
    Choice,
    /// `∧`: all children, in any interleaving.
    Concurrency,
    /// `↺`: the body, then any number of times the redo part and the body.
    Loop,
}

impl Operator {
    /// Returns the sign of the operator in the notation, such as `→`.
    ///
    /// ```
    /// use oceldb::models::Operator;
    ///
    /// assert_eq!(Operator::Loop.symbol(), '↺');
    /// ```
    pub fn symbol(self) -> char {
        match self {
            Self::Sequence => '→',
            Self::Choice => '×',
            Self::Concurrency => '∧',
            Self::Loop => '↺',
        }
    }
}

/// An operator was given too few children, or a loop not exactly two.
///
/// Returned by [`ProcessTree::operator`].
///
/// # Examples
///
/// ```
/// use oceldb::models::{Operator, ProcessTree as T};
///
/// let error = T::operator(Operator::Loop, vec![T::tau()]).unwrap_err();
/// assert_eq!((error.operator(), error.children()), (Operator::Loop, 1));
/// assert_eq!(error.to_string(), "↺ needs exactly two children, not 1");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArityError {
    operator: Operator,
    children: usize,
}

impl ArityError {
    /// Returns the operator.
    pub fn operator(self) -> Operator {
        self.operator
    }

    /// Returns how many children it was given.
    pub fn children(self) -> usize {
        self.children
    }
}

impl Display for ArityError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let needs = match self.operator {
            Operator::Loop => "exactly two",
            _ => "at least two",
        };
        let (operator, children) = (self.operator.symbol(), self.children);
        write!(f, "{operator} needs {needs} children, not {children}")
    }
}

impl Error for ArityError {}

impl ProcessTree {
    /// Returns a leaf that executes an activity, without object types.
    pub fn activity(name: &str) -> Self {
        Self(Node::Leaf(Leaf {
            activity: Some(name.into()),
            types: Vec::new(),
        }))
    }

    /// Returns a silent leaf, `τ`, that executes nothing, without object
    /// types.
    pub fn tau() -> Self {
        Self::skip::<&str>([])
    }

    /// Returns a silent leaf, `τ`, that objects of `types` may take, such as
    /// to skip a part of the tree.
    ///
    /// ```
    /// use oceldb::models::{Kind, ProcessTree as T};
    ///
    /// let tree = T::choice([T::skip(["container"]), T::skip(["vehicle"])]);
    /// let Kind::Leaf(tau) = tree.kind() else { unreachable!() };
    /// let types: Vec<_> = tau.types().map(|(otype, _)| otype).collect();
    /// assert_eq!(types, ["container", "vehicle"]);
    /// assert_eq!(tree.notation(), "τ");
    /// ```
    pub fn skip<S: AsRef<str>>(types: impl IntoIterator<Item = S>) -> Self {
        let mut types: Vec<Involved> = types
            .into_iter()
            .map(|t| (t.as_ref().into(), Involvement::default(), Arc::default()))
            .collect();
        types.sort();
        types.dedup_by(|a, b| a.0 == b.0);
        Self(Node::Leaf(Leaf {
            activity: None,
            types,
        }))
    }

    /// Returns the children one after the other, `→`.
    ///
    /// Fewer than two children do not compile. Use [`Self::operator`] if
    /// the number is only known at run time.
    pub fn sequence<const N: usize>(children: [Self; N]) -> Self {
        const { assert!(N >= 2, "an operator needs at least two children") };
        Self::combine(Operator::Sequence, children.into())
    }

    /// Returns a choice of exactly one of the children, `×`.
    ///
    /// The children are sorted, and only one `τ` stays, with the object types
    /// of all of them. A choice between `τ` and `τ` is `τ`.
    pub fn choice<const N: usize>(children: [Self; N]) -> Self {
        const { assert!(N >= 2, "an operator needs at least two children") };
        Self::combine(Operator::Choice, children.into())
    }

    /// Returns all children in any interleaving, `∧`.
    ///
    /// The children are sorted.
    pub fn concurrency<const N: usize>(children: [Self; N]) -> Self {
        const { assert!(N >= 2, "an operator needs at least two children") };
        Self::combine(Operator::Concurrency, children.into())
    }

    /// Returns the body, then any number of times `redo` and the body
    /// again, `↺`.
    ///
    /// `loop` is a keyword in Rust, hence the name.
    pub fn looping(body: Self, redo: Self) -> Self {
        Self::combine(Operator::Loop, vec![body, redo])
    }

    /// Returns an operator with children whose number is only known at
    /// run time.
    ///
    /// The other constructors check the number when compiling. This is for
    /// code that makes trees, such as a miner.
    ///
    /// # Errors
    ///
    /// Returns an [`ArityError`] if an operator gets fewer than two
    /// children, or a loop not exactly two.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::models::{Operator, ProcessTree as T};
    ///
    /// let leaves: Vec<_> = ["c", "a", "b"].into_iter().map(T::activity).collect();
    /// let tree = T::operator(Operator::Concurrency, leaves)?;
    /// assert_eq!(tree.notation(), "∧(a, b, c)");
    /// # Ok::<(), oceldb::models::ArityError>(())
    /// ```
    pub fn operator(operator: Operator, children: Vec<Self>) -> Result<Self, ArityError> {
        let fits = match operator {
            Operator::Loop => children.len() == 2,
            _ => children.len() >= 2,
        };
        if !fits {
            let children = children.len();
            return Err(ArityError { operator, children });
        }
        Ok(Self::combine(operator, children))
    }

    /// The operator with its children, in normal form. The number of
    /// children fits the operator.
    fn combine(operator: Operator, children: Vec<Self>) -> Self {
        let mut flat = Vec::with_capacity(children.len());
        for child in children {
            match child.0 {
                Node::Operator(inner, grandchildren)
                    if inner == operator && operator != Operator::Loop =>
                {
                    flat.extend(grandchildren);
                }
                node => flat.push(Self(node)),
            }
        }
        if matches!(operator, Operator::Choice | Operator::Concurrency) {
            flat.sort();
        }
        if operator == Operator::Choice {
            // Choosing between doing nothing and doing nothing is one choice,
            // which all their types may take.
            let silent = |tree: &Self| matches!(&tree.0, Node::Leaf(leaf) if leaf.is_silent());
            if flat.iter().filter(|c| silent(c)).count() > 1 {
                let mut types: Vec<Box<str>> = Vec::new();
                for child in flat.iter().filter(|c| silent(c)) {
                    if let Node::Leaf(leaf) = &child.0 {
                        types.extend(leaf.types.iter().map(|(t, _, _)| t.clone()));
                    }
                }
                flat.retain(|c| !silent(c));
                flat.push(Self::skip(types));
                flat.sort();
            }
            if let [only] = flat.as_mut_slice() {
                return std::mem::replace(only, Self::tau());
            }
        }
        Self(Node::Operator(operator, flat))
    }

    /// Returns what the tree is, with its children.
    ///
    /// See [`Kind`] for walking a tree.
    pub fn kind(&self) -> Kind<'_> {
        match &self.0 {
            Node::Leaf(leaf) => Kind::Leaf(leaf),
            Node::Operator(operator, children) => match (operator, children.as_slice()) {
                (Operator::Choice, children) => Kind::Choice(children),
                (Operator::Concurrency, children) => Kind::Concurrency(children),
                (Operator::Loop, [body, redo]) => Kind::Loop { body, redo },
                // A loop always has two children, so only a sequence is left.
                (_, children) => Kind::Sequence(children),
            },
        }
    }

    /// The operator and the children, unless the tree is a leaf.
    pub(crate) fn operator_and_children(&self) -> Option<(Operator, &[ProcessTree])> {
        match &self.0 {
            Node::Operator(operator, children) => Some((*operator, children)),
            _ => None,
        }
    }

    /// Returns the leaves, `τ` included, from left to right.
    ///
    /// An activity in several leaves is returned once for each. Walks the
    /// tree without recursion.
    ///
    /// ```
    /// use oceldb::models::ProcessTree as T;
    ///
    /// let tree = T::sequence([T::activity("a"), T::tau(), T::activity("b")]);
    /// let names: Vec<_> = tree.leaves().map(|leaf| leaf.activity()).collect();
    /// assert_eq!(names, [Some("a"), None, Some("b")]);
    /// ```
    pub fn leaves(&self) -> impl Iterator<Item = &Leaf> + Clone {
        // The subtrees still to visit, the next one last.
        let mut todo = vec![self];
        std::iter::from_fn(move || {
            while let Some(tree) = todo.pop() {
                match &tree.0 {
                    Node::Leaf(leaf) => return Some(leaf),
                    Node::Operator(_, children) => todo.extend(children.iter().rev()),
                }
            }
            None
        })
    }

    /// Returns the tree whose leaves have the object types their activity
    /// involves, with how it involves them.
    ///
    /// A leaf whose activity involves no type gets none. Types the tree had
    /// before are replaced, except those of `τ`, which has no events. As annotated leaves sort differently, the order
    /// of the children of `×` and `∧` may change.
    /// [`InductiveMiner`](crate::discovery::InductiveMiner) returns an
    /// annotated tree.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::models::Involvements;
    /// use oceldb::models::ProcessTree as T;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(0))
    ///     .link("e1", "o1", None)
    ///     .build()?;
    ///
    /// let tree = T::choice([T::activity("pay"), T::activity("refund")]);
    /// let annotated = tree.annotate(&Involvements::new(&ocel));
    /// let types: Vec<usize> = annotated.leaves().map(|leaf| leaf.types().len()).collect();
    /// assert_eq!(types, [1, 0]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn annotate(&self, involvements: &Involvements) -> Self {
        self.annotate_with(involvements, 0.0)
    }

    /// [`Self::annotate`], with arcs that leave out convergence and
    /// deficiency rarer than `ratio` of the events.
    pub(crate) fn annotate_with(&self, involvements: &Involvements, ratio: f64) -> Self {
        let mut types: RapidHashMap<&str, Vec<Involved>> = RapidHashMap::default();
        for (otype, activity, involvement) in involvements {
            let arc = Arc::of(involvement, ratio);
            types
                .entry(activity)
                .or_default()
                .push((otype.into(), involvement, arc));
        }
        for of in types.values_mut() {
            of.sort();
        }
        self.with_types(&types)
    }

    fn with_types(&self, types: &RapidHashMap<&str, Vec<Involved>>) -> Self {
        match &self.0 {
            Node::Leaf(Leaf {
                activity: Some(activity),
                ..
            }) => Self(Node::Leaf(Leaf {
                activity: Some(activity.clone()),
                types: types.get(&**activity).cloned().unwrap_or_default(),
            })),
            Node::Leaf(tau) => Self(Node::Leaf(tau.clone())),
            // Types take part in the order of the children, so it may change.
            Node::Operator(operator, children) => {
                let children = children
                    .iter()
                    .map(|child| child.with_types(types))
                    .collect();
                Self::combine(*operator, children)
            }
        }
    }

    /// Returns the tree in the notation `→(place, ×(pay, τ))`.
    ///
    /// Names are written as they are, so a name with a comma or a
    /// parenthesis makes the text ambiguous. Compare trees with `==`
    /// instead of their notation.
    pub fn notation(&self) -> String {
        let mut text = String::new();
        self.write(&mut text);
        text
    }

    fn write(&self, text: &mut String) {
        match &self.0 {
            Node::Leaf(leaf) => text.push_str(leaf.activity().unwrap_or("τ")),
            Node::Operator(operator, children) => {
                text.push(operator.symbol());
                text.push('(');
                for (i, child) in children.iter().enumerate() {
                    if i > 0 {
                        text.push_str(", ");
                    }
                    child.write(text);
                }
                text.push(')');
            }
        }
    }
}

impl fmt::Debug for ProcessTree {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "ProcessTree({})", self.notation())
    }
}
