//! Public traversal semantics, from the OCEL builder to the Arrow result.

use arrow_array::{Array, LargeStringArray, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, TimeUnit};
use oceldb::query::Traversal;
use oceldb::{Direction, OCEL, Query, QueryError, Timestamp};

#[path = "query/cardinality.rs"]
mod cardinality;
#[path = "query/convenience.rs"]
mod convenience;
#[path = "query/ids.rs"]
mod ids;
#[path = "query/intermediate.rs"]
mod intermediate;
#[path = "query/reachable.rs"]
mod reachable;

fn time(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

fn orders() -> OCEL {
    OCEL::builder()
        .object("a", "order")
        .object("b", "order")
        .object("i", "item")
        .object("alone", "item")
        .event("a", "ship", time(10))
        .event("p", "pay", time(-1))
        .event("b", "ship", time(-1))
        .event("idle", "wait", time(20))
        .link("a", "a", Some("main"))
        .link("a", "a", Some("main"))
        .link("a", "i", Some(""))
        .link("p", "a", None)
        .link("p", "b", None)
        .link("b", "b", Some("main"))
        .relation("a", "i", Some("contains"))
        .relation("a", "i", Some("contains"))
        .relation("b", "i", None)
        .relation("i", "i", Some("self"))
        .build()
        .unwrap()
}

fn text<'a>(batch: &'a RecordBatch, name: &str) -> Vec<Option<&'a str>> {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap()
        .iter()
        .collect()
}

fn assert_batches<S>(path: &Traversal<'_, S>, sizes: &[usize]) {
    let expected = path.collect().unwrap();
    let mut batches = path.batches().unwrap();
    let mut offset = 0;
    for &size in sizes {
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(batch, expected.slice(offset, size));
        offset += size;
    }
    assert_eq!(offset, expected.num_rows());
    assert!(batches.next().is_none());
    assert!(
        batches.next().is_none(),
        "an exhausted stream must stay empty"
    );
}

#[test]
fn batches_resume_open_edges_and_deduplicate_across_batches_and_roots() {
    let mut builder = OCEL::builder()
        .event("a", "pack", time(0))
        .event("b", "ship", time(1))
        .object("box", "box");
    for i in 0..4096 {
        let id = i.to_string();
        builder = builder
            .object(&id, "item")
            .link("a", &id, None)
            .link("b", &id, Some("shipped"))
            .relation(&id, "box", None);
    }
    // The first link after the boundary repeats an earlier endpoint.
    // The next one reaches a new object before the second event starts.
    let ocel = builder
        .link("a", "0", Some("copy"))
        .link("a", "box", None)
        .build()
        .unwrap();
    let query = Query::new(&ocel);
    let links = query.events().links();
    assert_batches(&links, &[4096, 4096, 2]);
    let objects = links.objects();
    assert_batches(&objects, &[4096, 1]);
    assert_batches(&objects.relations(Direction::Outgoing), &[4096]);
    assert_batches(&query.objects(), &[4096, 1]);

    // Resume the outer event even when a witness opened its own relation walk.
    let packed = query
        .events()
        .links()
        .filter(|link| link.objects().relations(Direction::Outgoing).exists());
    assert_batches(&packed, &[4096, 4096, 1]);
}

#[test]
fn dropping_a_partial_stream_keeps_its_batches_and_other_runs_intact() {
    let first = {
        let mut builder = OCEL::builder().object("item", "item");
        for i in 0..4097 {
            let id = i.to_string();
            builder = builder
                .event(&id, "update", time(i))
                .link(&id, "item", None);
        }
        let ocel = builder.build().unwrap();
        let events = Query::new(&ocel).objects().links().events();
        let mut partial = events.batches().unwrap();
        let mut complete = events.batches().unwrap();
        let first = partial.next().unwrap().unwrap();
        assert_eq!(first, complete.next().unwrap().unwrap());
        drop(partial);
        let last = complete.next().unwrap().unwrap();
        assert_eq!(text(&last, "id"), [Some("4096")]);
        assert!(complete.next().is_none());
        first
    };
    assert_eq!(first.num_rows(), 4096);
    assert_eq!(text(&first, "id")[4095], Some("4095"));
}

#[test]
fn event_batch_owns_utc_timestamps_and_text_after_the_store_is_dropped() {
    let batch = Query::new(&orders())
        .events()
        .filter(|e| e.time().ge(time(-1)).and(e.time().lt(time(20))))
        .collect()
        .unwrap();
    assert_eq!(text(&batch, "id"), [Some("p"), Some("b"), Some("a")]);
    assert_eq!(
        text(&batch, "activity"),
        [Some("pay"), Some("ship"), Some("ship")]
    );
    let times = batch.column_by_name("time").unwrap();
    assert_eq!(
        times.data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        times
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .values()
            .as_ref(),
        &[-1, -1, 10]
    );
    assert!(batch.schema().fields().iter().all(|f| !f.is_nullable()));
}

#[test]
fn time_bounds_preserve_ties_and_cover_the_full_timestamp_domain() {
    let ocel = OCEL::builder()
        .event("last", "a", time(i64::MAX))
        .event("first", "a", time(i64::MIN))
        .event("x", "a", time(0))
        .event("y", "b", time(0))
        .event("z", "a", time(0))
        .build()
        .unwrap();
    let q = Query::new(&ocel);
    for bound in [i64::MIN, -1, 0, 1, i64::MAX].map(time) {
        let expected = |compare: fn(Timestamp, Timestamp) -> bool| {
            ocel.events()
                .filter(|e| compare(e.time(), bound))
                .map(|e| Some(e.id()))
                .collect::<Vec<_>>()
        };
        let events = q.events();
        let eq = events
            .clone()
            .filter(|e| e.time().eq(bound))
            .collect()
            .unwrap();
        let lt = events
            .clone()
            .filter(|e| e.time().lt(bound))
            .collect()
            .unwrap();
        let le = events
            .clone()
            .filter(|e| e.time().le(bound))
            .collect()
            .unwrap();
        let gt = events
            .clone()
            .filter(|e| e.time().gt(bound))
            .collect()
            .unwrap();
        let ge = events.filter(|e| e.time().ge(bound)).collect().unwrap();
        assert_eq!(text(&eq, "id"), expected(|a, b| a == b));
        assert_eq!(text(&lt, "id"), expected(|a, b| a < b));
        assert_eq!(text(&le, "id"), expected(|a, b| a <= b));
        assert_eq!(text(&gt, "id"), expected(|a, b| a > b));
        assert_eq!(text(&ge, "id"), expected(|a, b| a >= b));
    }

    // The activity index skips "y", which has the very same timestamp.
    let tied = q
        .events()
        .filter(|e| e.time().le(time(0)).and(e.activity().eq("a")))
        .filter(|e| e.time().ge(time(0)))
        .collect()
        .unwrap();
    assert_eq!(text(&tied, "id"), [Some("x"), Some("z")]);
    let empty = q
        .events()
        .filter(|e| e.time().gt(time(0)).and(e.time().le(time(0))));
    assert_eq!(empty.collect().unwrap().num_rows(), 0);
    assert!(matches!(
        empty.filter(|e| e.activity().eq("unknown")).collect(),
        Err(QueryError::UnknownActivity(_))
    ));
}

#[test]
fn time_bounds_respect_boolean_scope_and_the_role_being_filtered() {
    let ocel = orders();
    let q = Query::new(&ocel);
    let outside = q
        .events()
        .filter(|e| (!e.time().ge(time(0))).or(e.time().gt(time(10))))
        .collect()
        .unwrap();
    assert_eq!(text(&outside, "id"), [Some("p"), Some("b"), Some("idle")]);
    let payment = q
        .events()
        .filter(|e| e.time().eq(time(10)))
        .links()
        .objects()
        .links()
        .events()
        .filter(|e| e.time().lt(time(0)))
        .collect()
        .unwrap();
    assert_eq!(text(&payment, "id"), [Some("p")]);
    let no_match = q
        .events()
        .filter(|e| e.id().eq("a").and(e.time().lt(time(10))))
        .collect()
        .unwrap();
    assert_eq!(no_match.num_rows(), 0);
}

#[test]
fn repeated_execution_preserves_occurrences_and_projects_distinct_endpoints() {
    let ocel = orders();
    let links = Query::new(&ocel)
        .events()
        .filter(|e| e.activity().eq("ship"))
        .links()
        .filter(|l| l.qualifier().eq("main"));
    let batch = links.collect().unwrap();
    assert_eq!(batch, links.collect().unwrap());
    assert_eq!(text(&batch, "event"), [Some("b"), Some("a"), Some("a")]);
    assert_eq!(text(&batch, "object"), [Some("b"), Some("a"), Some("a")]);
    assert_eq!(text(&batch, "qualifier"), [Some("main"); 3]);
    let objects = links.objects();
    let batch = objects.collect().unwrap();
    assert_eq!(text(&batch, "otype"), [Some("order"); 2]);
    let payments = objects.links().events().filter(|e| e.activity().eq("pay"));
    assert_eq!(text(&payments.collect().unwrap(), "id"), [Some("p")]);
}

#[test]
fn growing_projections_remember_earlier_keys_in_first_encounter_order() {
    // Both paths start inline. The larger domain also goes through a
    // sparse set before reaching the bitmap. Exercise word boundaries
    // and the last position in a partially occupied word.
    for count in [131, 16_385] {
        let mut builder =
            OCEL::builder()
                .event("first", "send", time(0))
                .event("second", "send", time(1));
        for id in 0..count {
            builder = builder.object(&id.to_string(), "item");
        }
        let ids: Vec<_> = [count - 1, 64, 0, 63, 127, 1, 65]
            .into_iter()
            .chain(2..14)
            .map(|id| id.to_string())
            .collect();
        for id in &ids[..10] {
            builder = builder.link("first", id, None);
        }
        // Revisit every key across roots and again after the last promotion.
        for id in &ids {
            builder = builder.link("second", id, None);
        }
        for id in ids.iter().rev() {
            builder = builder.link("second", id, Some("copy"));
        }

        let ocel = builder.build().unwrap();
        let events = Query::new(&ocel).events();
        let first = events
            .clone()
            .filter(|e| e.id().eq("first"))
            .links()
            .objects();
        let expected: Vec<_> = ids.iter().map(|id| Some(id.as_str())).collect();
        assert_eq!(text(&first.collect().unwrap(), "id"), expected[..10]);
        let all = events.links().objects();
        assert_eq!(text(&all.collect().unwrap(), "id"), expected);
        assert_eq!(text(&all.collect().unwrap(), "id"), expected);
    }
}

#[test]
fn event_projection_uses_event_positions_even_with_only_one_object() {
    let mut builder = OCEL::builder().object("item", "item");
    let ids: Vec<_> = (0..131).map(|id| id.to_string()).collect();
    for id in &ids {
        builder = builder
            .event(id, "update", time(0))
            .link(id, "item", None)
            .link(id, "item", Some("copy"));
    }
    let ocel = builder.build().unwrap();
    let events = Query::new(&ocel)
        .objects()
        .links()
        .events()
        .collect()
        .unwrap();
    let expected: Vec<_> = ids.iter().map(|id| Some(id.as_str())).collect();
    assert_eq!(text(&events, "id"), expected);
}

#[test]
fn incoming_occurrences_keep_their_orientation_and_each_projection_has_its_own_set() {
    let ocel = orders();
    let incoming = Query::new(&ocel)
        .objects()
        .filter(|o| o.id().eq("i"))
        .relations(Direction::Incoming);
    let batch = incoming.collect().unwrap();
    assert_eq!(
        text(&batch, "source"),
        [Some("a"), Some("a"), Some("b"), Some("i")]
    );
    assert_eq!(text(&batch, "target"), [Some("i"); 4]);
    assert_eq!(
        text(&batch, "qualifier"),
        [Some("contains"), Some("contains"), None, Some("self")]
    );
    let sources = incoming.sources();
    assert_eq!(sources.collect().unwrap().num_rows(), 3);
    let targets = sources
        .relations(Direction::Outgoing)
        .targets()
        .collect()
        .unwrap();
    assert_eq!(text(&targets, "id"), [Some("i")]);
}

#[test]
fn missing_qualifiers_are_unknown_in_comparisons_and_distinct_from_empty_text() {
    let ocel = orders();
    let links = Query::new(&ocel).events().links();
    let missing = links
        .clone()
        .filter(|l| l.qualifier().is_null())
        .collect()
        .unwrap();
    assert_eq!(text(&missing, "qualifier"), [None, None]);
    let other = links
        .clone()
        .filter(|l| !l.qualifier().eq("main"))
        .collect()
        .unwrap();
    assert_eq!(text(&other, "qualifier"), [Some("")]);
    let both = links
        .filter(|l| l.qualifier().eq("").or(l.qualifier().is_null()))
        .collect()
        .unwrap();
    assert_eq!(both.num_rows(), 3);
}

fn single_link() -> OCEL {
    OCEL::builder()
        .object("i", "item")
        .event("e", "ship", time(0))
        .link("e", "i", None)
        .build()
        .unwrap()
}

#[test]
fn compound_filters_handle_all_three_qualifier_truth_values() {
    let ocel = single_link();
    let links = Query::new(&ocel).events().links();

    // In the order false < unknown < true, AND is min and OR is max.
    for left in 0..3 {
        for right in 0..3 {
            for (and, expected) in [(true, left.min(right)), (false, left.max(right))] {
                for negate in [false, true] {
                    let batch = links
                        .clone()
                        .filter(|l| {
                            let values = [
                                !l.qualifier().is_null(),
                                l.qualifier().eq("main"),
                                l.qualifier().is_null(),
                            ];
                            let a = values[left].clone();
                            let b = values[right].clone();
                            let condition = if and { a.and(b) } else { a.or(b) };
                            if negate { !condition } else { condition }
                        })
                        .collect()
                        .unwrap();
                    let keep = expected == if negate { 0 } else { 2 };
                    assert_eq!(
                        batch.num_rows(),
                        usize::from(keep),
                        "left={left}, right={right}, and={and}, negate={negate}"
                    );
                }
            }
        }
    }
}

#[test]
fn long_boolean_filters_can_be_cloned_collected_and_dropped() {
    let ocel = orders();
    let events = Query::new(&ocel).events();
    let disjunction = events.clone().filter(|e| {
        let mut p = e.id().eq("missing");
        for _ in 0..16_384 {
            p = p.or(e.id().eq("missing"));
        }
        p.or(e.id().eq("p"))
    });
    assert_eq!(
        text(&disjunction.clone().collect().unwrap(), "id"),
        [Some("p")]
    );

    let mixed = events.filter(|e| {
        let mut p = e.id().eq("p");
        for _ in 0..8_192 {
            p = e.id().eq("missing").or(p.and(!e.time().gt(time(0))));
        }
        p.and(e.time().eq(time(-1)))
    });
    assert_eq!(text(&mixed.clone().collect().unwrap(), "id"), [Some("p")]);
}

#[test]
fn only_nested_existence_checks_count_towards_the_depth_limit() {
    let ocel = single_link();
    let events = Query::new(&ocel).events();
    let nested = |levels| {
        events.clone().filter(|e| {
            let mut p = e.id().eq("e");
            for _ in 0..levels {
                p = e.links().filter(|_| p).exists();
            }
            p
        })
    };
    assert_eq!(text(&nested(64).collect().unwrap(), "id"), [Some("e")]);
    for depth in [65, 8192] {
        assert!(matches!(
            nested(depth).clone().collect(),
            Err(QueryError::InvalidPlan(_))
        ));
    }
    let siblings = events.filter(|e| {
        let mut p = e.links().exists();
        for _ in 0..128 {
            p = p.and(e.links().exists());
        }
        p
    });
    assert_eq!(siblings.collect().unwrap().num_rows(), 1);
}

#[test]
fn existence_checks_one_witness_at_a_time_and_keeps_correlated_roles() {
    let ocel = orders();
    let events = Query::new(&ocel).events();
    let paid = events
        .clone()
        .filter(|e| e.activity().eq("ship"))
        .filter(|ship| {
            ship.links()
                .objects()
                .filter(|order| {
                    order.otype().eq("order").and(
                        order
                            .links()
                            .events()
                            .filter(|payment| {
                                payment
                                    .activity()
                                    .eq("pay")
                                    .and(payment.time().lt(ship.time()))
                            })
                            .exists(),
                    )
                })
                .exists()
        });
    assert_eq!(text(&paid.collect().unwrap(), "id"), [Some("a")]);
    let same_link = events.clone().filter(|e| {
        e.links()
            .filter(|l| l.qualifier().eq("main"))
            .objects()
            .filter(|o| o.otype().eq("item"))
            .exists()
    });
    assert_eq!(same_link.collect().unwrap().num_rows(), 0);
    let separate_links = events.clone().filter(|e| {
        e.links().filter(|l| l.qualifier().eq("main")).exists().and(
            e.links()
                .objects()
                .filter(|o| o.otype().eq("item"))
                .exists(),
        )
    });
    assert_eq!(text(&separate_links.collect().unwrap(), "id"), [Some("a")]);
    let idle = events.filter(|e| !e.links().exists()).collect().unwrap();
    assert_eq!(text(&idle, "id"), [Some("idle")]);
}

#[test]
fn a_witness_can_be_reused_after_its_local_roles_leave_scope() {
    let ocel = orders();
    let batch = Query::new(&ocel)
        .events()
        .filter(|e| {
            let main = e.links().filter(|l| l.qualifier().eq("main")).exists();
            main.clone().and(main)
        })
        .links()
        .objects()
        .collect()
        .unwrap();
    assert_eq!(text(&batch, "id"), [Some("b"), Some("a"), Some("i")]);
}

#[test]
fn a_sibling_path_cannot_read_a_previous_witness() {
    let ocel = orders();
    let query = Query::new(&ocel).events().filter(|e| {
        let mut previous = None;
        let first = e
            .links()
            .filter(|l| {
                previous = Some(l.qualifier());
                l.qualifier().eq("main")
            })
            .exists();
        let second = e
            .links()
            .filter(|l| l.qualifier().eq(previous.unwrap()))
            .exists();
        first.and(second)
    });
    let error = query.collect().unwrap_err();
    assert!(matches!(error, QueryError::InvalidPlan(_)));
    assert!(error.to_string().contains("outside its scope"));
}

#[test]
fn edge_existence_keeps_missing_empty_and_unknown_qualifiers_separate() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let empty = query
        .events()
        .filter(|e| {
            e.links()
                .filter(|l| l.qualifier().eq(""))
                .objects()
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&empty, "id"), [Some("a")]);
    let missing = query
        .objects()
        .filter(|o| o.links().filter(|l| l.qualifier().is_null()).exists())
        .collect()
        .unwrap();
    assert_eq!(text(&missing, "id"), [Some("a"), Some("b")]);
    let unknown = query
        .events()
        .filter(|e| e.links().filter(|l| l.qualifier().eq("unknown")).exists())
        .collect()
        .unwrap();
    assert_eq!(unknown.num_rows(), 0);
    let incoming = query
        .objects()
        .filter(|o| {
            o.relations(Direction::Incoming)
                .filter(|r| r.qualifier().is_null())
                .sources()
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&incoming, "id"), [Some("i")]);
}

#[test]
fn a_qualifier_on_an_enclosing_link_is_not_a_filter_on_the_inner_link() {
    let ocel = orders();
    let links = Query::new(&ocel)
        .events()
        .links()
        .filter(|outer| {
            outer
                .events()
                .links()
                .filter(|inner| outer.qualifier().eq("main").and(inner.qualifier().eq("")))
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&links, "event"), [Some("a"), Some("a")]);
    assert_eq!(text(&links, "qualifier"), [Some("main"), Some("main")]);
}

#[test]
fn a_unique_intermediate_event_preserves_the_order_and_multiplicity_of_later_links() {
    let ocel = orders();
    let delivered = Query::new(&ocel)
        .objects()
        .filter(|o| o.otype().eq("item"))
        .relations(Direction::Incoming)
        .filter(|r| r.qualifier().eq("contains"))
        .sources()
        .links()
        .filter(|l| l.qualifier().eq("main"))
        .events();
    // Both "a" and "b" have main links, but only "a" has a matching contains relation.
    let links = delivered
        .clone()
        .filter(|e| e.activity().eq("ship").and(e.id().eq("a")))
        .links()
        .collect()
        .unwrap();
    assert_eq!(text(&links, "object"), [Some("a"), Some("a"), Some("i")]);
    for id in ["b", "absent"] {
        let empty = delivered
            .clone()
            .filter(|e| e.id().eq(id))
            .links()
            .collect()
            .unwrap();
        assert_eq!(empty.num_rows(), 0);
    }
}

#[test]
fn reversed_prefix_and_forward_suffix_have_independent_projections_on_each_run() {
    let ocel = orders();
    let path = Query::new(&ocel)
        .objects()
        .filter(|o| o.otype().eq("item"))
        .relations(Direction::Incoming)
        .filter(|r| r.qualifier().eq("contains"))
        .sources()
        .links()
        .events()
        .filter(|e| e.id().eq("a"))
        .links()
        .objects();

    // The backwards search visits both objects before the forward path
    // reaches them again. Only the parallel links to "a" collapse here.
    let expected = path.collect().unwrap();
    assert_eq!(text(&expected, "id"), [Some("a"), Some("i")]);
    std::thread::scope(|scope| {
        let other = scope.spawn(|| path.collect().unwrap());
        assert_eq!(path.collect().unwrap(), expected);
        assert_eq!(other.join().unwrap(), expected);
    });
}

#[test]
fn a_final_object_id_requires_a_witness_through_the_correct_occurrences() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let items = query
        .events()
        .filter(|e| e.time().eq(time(10)))
        .links()
        .filter(|l| l.qualifier().eq("main"))
        .objects()
        .relations(Direction::Outgoing)
        .filter(|r| r.qualifier().eq("contains"))
        .targets();
    let found = items.clone().filter(|o| o.id().eq("i")).collect().unwrap();
    assert_eq!(text(&found, "id"), [Some("i")]);
    assert_eq!(
        items
            .filter(|o| o.id().eq("alone"))
            .collect()
            .unwrap()
            .num_rows(),
        0
    );
    let invalid = query
        .events()
        .filter(|e| e.activity().eq("absent"))
        .links()
        .objects()
        .filter(|o| o.id().eq("does not exist"));
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::UnknownActivity(_))
    ));
}

#[test]
fn long_traversals_can_revisit_the_same_object() {
    let ocel = OCEL::builder()
        .object("i", "item")
        .relation("i", "i", None)
        .build()
        .unwrap();
    let mut path = Query::new(&ocel).objects();
    for _ in 0..4096 {
        path = path.relations(Direction::Outgoing).targets();
    }
    assert_eq!(text(&path.collect().unwrap(), "id"), [Some("i")]);
}

#[test]
fn a_nested_witness_resumes_the_outer_walk_at_the_next_occurrence() {
    let ocel = orders();
    let batch = Query::new(&ocel)
        .events()
        .filter(|e| e.id().eq("a"))
        .links()
        .filter(|link| {
            link.objects()
                .links()
                .filter(|other| other.qualifier().eq(link.qualifier()))
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(
        text(&batch, "qualifier"),
        [Some("main"), Some("main"), Some("")]
    );
}

#[test]
fn an_incoming_relation_can_compare_both_ends_to_the_outer_object() {
    let ocel = orders();
    let batch = Query::new(&ocel)
        .objects()
        .filter(|target| {
            target
                .relations(Direction::Incoming)
                .filter(|r| r.qualifier().eq("self"))
                .sources()
                .filter(|source| source.id().eq(target.id()))
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&batch, "id"), [Some("i")]);
}

#[test]
fn catalogue_errors_precede_scanning_even_for_empty_or_short_circuited_branches() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let invalid = query
        .objects()
        .filter(|o| o.id().eq("missing"))
        .filter(|o| {
            o.links()
                .events()
                .filter(|e| e.activity().eq("shpi"))
                .exists()
        });
    assert!(matches!(invalid.collect(), Err(QueryError::UnknownActivity(s)) if s == "shpi"));
    assert!(matches!(invalid.batches(), Err(QueryError::UnknownActivity(s)) if s == "shpi"));
    let invalid = query
        .objects()
        .filter(|o| o.id().eq(o.id()).or(o.otype().eq("itm")));
    assert!(matches!(invalid.collect(), Err(QueryError::UnknownOType(s)) if s == "itm"));
    assert!(matches!(invalid.batches(), Err(QueryError::UnknownOType(s)) if s == "itm"));
}

#[test]
fn empty_results_keep_the_output_schema_including_nullable_qualifiers() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let links = query.objects().filter(|o| o.otype().eq("item")).links();
    let one = links.collect().unwrap();
    let missing = links.filter(|l| l.qualifier().eq("missing"));
    assert_batches(&missing, &[]);
    let none = missing.collect().unwrap();
    assert_eq!(one.schema(), none.schema());
    assert!(
        one.schema()
            .field_with_name("qualifier")
            .unwrap()
            .is_nullable()
    );
    assert_eq!(none.num_rows(), 0);
    let empty = OCEL::builder().activity("ship").build().unwrap();
    assert_batches(&Query::new(&empty).events(), &[]);
    let events = Query::new(&empty)
        .events()
        .filter(|e| e.activity().eq("ship"))
        .collect()
        .unwrap();
    assert_eq!(events.num_rows(), 0);
    assert_eq!(events.schema(), query.events().collect().unwrap().schema());
}
