//! Process trees: their normal form, how to read them, and annotations.

use oceldb::discovery::DirectlyFollowsMiner;
use oceldb::models::{Involvements, Kind, Operator, ProcessTree as T};
use oceldb::{OCEL, Timestamp};

fn a(name: &str) -> T {
    T::activity(name)
}

#[test]
fn nested_operators_of_the_same_kind_are_one() {
    let tree = T::sequence([a("a"), T::sequence([a("b"), a("c")])]);
    assert_eq!(tree, T::sequence([a("a"), a("b"), a("c")]));
    assert_eq!(tree.notation(), "→(a, b, c)");
    let tree = T::choice([
        T::choice([a("x"), a("y")]),
        T::concurrency([a("b"), a("c")]),
    ]);
    assert_eq!(tree.notation(), "×(x, y, ∧(b, c))");
    // A loop does not merge, as ↺(↺(a, b), c) means something else.
    let tree = T::looping(T::looping(a("a"), a("b")), a("c"));
    assert_eq!(tree.notation(), "↺(↺(a, b), c)");
}

#[test]
fn a_choice_has_at_most_one_tau() {
    let tree = T::choice([T::tau(), T::choice([T::tau(), a("a")]), a("b")]);
    assert_eq!(tree.notation(), "×(a, b, τ)");
    assert_eq!(T::choice([T::tau(), T::tau()]), T::tau());
    assert_eq!(T::concurrency([T::tau(), T::tau()]).notation(), "∧(τ, τ)");
}

#[test]
fn only_choice_and_concurrency_sort_their_children() {
    assert_eq!(T::choice([a("b"), a("a")]).notation(), "×(a, b)");
    assert_eq!(
        T::concurrency([a("b"), T::tau(), a("a")]).notation(),
        "∧(a, b, τ)"
    );
    assert_eq!(T::sequence([a("b"), a("a")]).notation(), "→(b, a)");
    assert_eq!(T::looping(a("b"), a("a")).notation(), "↺(b, a)");
    assert_ne!(T::sequence([a("b"), a("a")]), T::sequence([a("a"), a("b")]));
    let left = T::choice([T::sequence([a("a"), a("c")]), T::sequence([a("a"), a("b")])]);
    let right = T::choice([T::sequence([a("a"), a("b")]), T::sequence([a("a"), a("c")])]);
    assert_eq!(left, right);
    assert_eq!(left.notation(), "×(→(a, b), →(a, c))");
}

#[test]
fn trees_read_as_kinds() {
    let tree = T::sequence([a("a"), T::looping(a("b"), T::tau())]);
    let Kind::Sequence([first, second]) = tree.kind() else {
        panic!("{tree:?}");
    };
    let Kind::Leaf(first) = first.kind() else {
        panic!("{tree:?}");
    };
    assert_eq!((first.activity(), first.types().len()), (Some("a"), 0));
    let Kind::Loop { body, redo } = second.kind() else {
        panic!("{tree:?}");
    };
    assert_eq!((body.notation(), redo.notation()), ("b".into(), "τ".into()));
    let leaves: Vec<_> = tree.leaves().map(|leaf| leaf.activity()).collect();
    assert_eq!(leaves, [Some("a"), Some("b"), None]);
}

#[test]
fn operators_with_a_count_known_at_run_time_are_checked() {
    let tree = T::operator(Operator::Choice, vec![a("b"), a("a"), a("c")]);
    assert_eq!(tree, Ok(T::choice([a("a"), a("b"), a("c")])));
    let error = T::operator(Operator::Sequence, vec![a("a")]).unwrap_err();
    assert_eq!(
        (error.operator(), error.children()),
        (Operator::Sequence, 1)
    );
    assert_eq!(error.to_string(), "→ needs at least two children, not 1");
    let error = T::operator(Operator::Loop, vec![a("a"), a("b"), a("c")]).unwrap_err();
    assert_eq!(error.to_string(), "↺ needs exactly two children, not 3");
    assert!(T::operator(Operator::Concurrency, Vec::new()).is_err());
}

fn log() -> OCEL {
    let t = Timestamp::from_unix_micros;
    OCEL::builder()
        .object("o1", "order")
        .object("i1", "item")
        .object("i2", "item")
        .event("e1", "place", t(0))
        .event("e2", "pick", t(1))
        .event("e3", "pick", t(2))
        .link("e1", "o1", None)
        .link("e1", "i1", None)
        .link("e1", "i2", None)
        .link("e2", "i1", None)
        .link("e3", "i2", None)
        .build()
        .unwrap()
}

#[test]
fn annotating_gives_the_leaves_their_types() {
    let involvements = Involvements::new(&log());
    let tree = T::sequence([a("place"), a("pick"), a("other")]).annotate(&involvements);
    let types: Vec<_> = tree
        .leaves()
        .map(|leaf| {
            let types = leaf
                .types()
                .map(|(otype, of)| (otype, of.participations(), of.is_convergent()));
            (leaf.activity().unwrap_or("τ"), types.collect::<Vec<_>>())
        })
        .collect();
    let expected = [
        ("place", vec![("item", 2, true), ("order", 1, false)]),
        ("pick", vec![("item", 2, false)]),
        ("other", vec![]),
    ];
    assert_eq!(types, expected);
    assert_eq!(tree.annotate(&involvements), tree);
    assert_ne!(tree, T::sequence([a("place"), a("pick"), a("other")]));

    let shown = tree.to_string();
    assert!(
        shown.starts_with("→(place, pick, other)\ntypes: 3\n"),
        "{shown}"
    );
    assert_eq!(T::tau().to_string(), "τ\n");
}

#[test]
fn annotations_keep_the_normal_form() {
    // Before annotating, the leaves `pick` differ only by their types, which
    // decide the order. Afterwards they are equal, and `y` and `x` decide.
    let involvements = Involvements::new(&log());
    let annotated = T::sequence([a("pick"), a("x")]).annotate(&involvements);
    let left = T::choice([T::sequence([a("pick"), a("y")]), annotated]);
    let tree = left.annotate(&involvements);
    let right = T::choice([
        T::sequence([a("pick"), a("x")]),
        T::sequence([a("pick"), a("y")]),
    ]);
    assert_eq!(tree, right.annotate(&involvements));
    assert_eq!(tree.notation(), "×(→(pick, x), →(pick, y))");
}

#[test]
fn involvements_are_part_of_the_graph() {
    let involvements = Involvements::new(&log());
    assert_eq!(
        DirectlyFollowsMiner::new().mine(&log()).involvements(),
        &involvements
    );
    let place: Vec<_> = involvements.of("place").map(|(otype, _)| otype).collect();
    assert_eq!(place, ["order", "item"]);
    let item = involvements.get("item", "place").unwrap();
    assert_eq!((item.participations(), item.related_events()), (2, 1));
    assert_eq!(involvements.get("order", "pick"), None);
    assert_eq!(involvements.get("order", "nothing"), None);
    assert_eq!((&involvements).into_iter().count(), 3);
    assert!(involvements.to_string().starts_with("involvements: 3\n"));
}

#[test]
fn silent_leaves_keep_their_types_and_merge_in_a_choice() {
    let tree = T::choice([a("a"), T::skip(["box", "order"]), T::skip(["box"])]);
    assert_eq!(tree.notation(), "×(a, τ)");
    let Kind::Choice([_, tau]) = tree.kind() else {
        panic!("{tree:?}");
    };
    let Kind::Leaf(tau) = tau.kind() else {
        panic!("{tree:?}");
    };
    let types: Vec<_> = tau.types().map(|(otype, _)| otype).collect();
    assert_eq!((tau.is_silent(), types), (true, vec!["box", "order"]));
    assert_eq!(
        T::choice([T::skip(["a"]), T::skip(["b"])]),
        T::skip(["b", "a"])
    );
    assert_ne!(T::skip(["a"]), T::tau());
}
