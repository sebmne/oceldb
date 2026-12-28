"""Queries against a small log. What they mean is tested in Rust, so these
tests cover how Python writes a path and what it says about mistakes."""

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import polars
import pytest
from oceldb import OCEL, Direction, Query
from oceldb.expr import binding, field


def at(hour):
    return datetime(2024, 1, 1, hour, tzinfo=timezone.utc)


def event(id, activity, hour, links, **values):
    return {
        "id": id,
        "type": activity,
        "time": at(hour).isoformat(),
        "attributes": [{"name": n, "value": v} for n, v in values.items()],
        "relationships": [{"objectId": o, "qualifier": q} for o, q in links],
    }


def declare(name, **fields):
    return {"name": name, "attributes": [{"name": n, "type": t} for n, t in fields.items()]}


LOG = {
    "objectTypes": [declare("order", status="string"), declare("item")],
    "eventTypes": [
        declare("pay", amount="float"),
        declare("ship"),
        declare("count", size="integer"),
        declare("weigh", size="float"),
    ],
    "objects": [
        {
            "id": "o1",
            "type": "order",
            "attributes": [
                {"name": "status", "time": "1970-01-01T00:00:00Z", "value": "open"},
                {"name": "status", "time": at(6).isoformat(), "value": "shipped"},
            ],
            "relationships": [{"objectId": "i1", "qualifier": "contains"}],
        },
        {"id": "o2", "type": "order"},
        {
            "id": "i1",
            "type": "item",
            "relationships": [{"objectId": "i2", "qualifier": "contains"}],
        },
        {"id": "i2", "type": "item"},
    ],
    "events": [
        event("p1", "pay", 1, [("o1", "for")], amount=120.0),
        event("s1", "ship", 6, [("o1", "of"), ("i1", None)]),
        event("s2", "ship", 7, [("o2", "of")]),
        event("p2", "pay", 8, [("o2", "for")], amount=80.0),
        event("c1", "count", 9, [("i1", None)], size=3),
        event("w1", "weigh", 10, [("i1", None)], size=3.5),
    ],
}


@pytest.fixture(scope="module")
def query(tmp_path_factory):
    path = tmp_path_factory.mktemp("query") / "log.json"
    path.write_text(json.dumps(LOG))
    return Query(OCEL.read(path))


def ids(steps):
    return sorted(steps.collect()["id"])


def test_steps_lead_from_records_to_others(query):
    o1, i1 = query.objects().with_id("o1"), query.objects().with_id("i1")
    assert ids(o1.events()) == ["p1", "s1"]
    assert ids(o1.events_via("of")) == ["s1"]
    assert ids(o1.events().objects()) == ["i1", "o1"]
    assert ids(o1.events().objects_via("of")) == ["o1"]
    assert (ids(i1.targets()), ids(i1.sources())) == (["i2"], ["o1"])
    assert (ids(i1.targets_via("contains")), ids(i1.sources_via("x"))) == (["i2"], [])
    assert ids(i1.relations(Direction.Outgoing).sources()) == ["i1"]
    assert ids(i1.relations(Direction.Incoming).targets()) == ["i1"]
    links = query.events().with_id("s1").links()
    assert len(links.collect()) == 2
    assert ids(links.without_qualifier().objects()) == ["i1"]
    assert ids(links.with_qualifiers(["of", "for"]).objects()) == ["o1"]
    assert ids(links.events()) == ["s1"]


def test_steps_do_not_change_the_ones_before(query):
    orders = query.objects().with_otype("order")
    orders.events().with_activity("pay")
    assert ids(orders) == ["o1", "o2"]


def test_a_filter_compares_properties(query):
    events, objects = query.events(), query.objects()
    assert ids(events.filter(lambda e: e.value("amount") > 100)) == ["p1"]
    assert ids(events.filter(lambda e: e.value("amount") >= 80)) == ["p1", "p2"]
    assert ids(events.filter(lambda e: e.value("amount").is_in([80, 1.5]))) == ["p2"]
    assert ids(events.filter(lambda e: e.time() <= at(6))) == ["p1", "s1"]
    assert ids(events.filter(lambda e: at(9) < e.time())) == ["w1"]
    pay_or_ship = events.filter(lambda e: (e.activity() == "pay") | (e.activity() == "ship"))
    assert ids(pay_or_ship) == ["p1", "p2", "s1", "s2"]
    other = events.filter(lambda e: ~(e.activity() == "pay") & (e.activity() != "ship"))
    assert ids(other) == ["c1", "w1"]
    assert ids(events.filter(lambda e: e.value(field.float("size")) > 3)) == ["w1"]
    assert ids(events.filter(lambda e: e.value(field.integer("size")).is_not_null())) == ["c1"]
    assert ids(objects.filter(lambda o: o.value_at("status", at(1)) == "open")) == ["o1"]
    assert ids(objects.filter(lambda o: o.values("status").any(lambda v: v == "shipped"))) == ["o1"]
    assert ids(
        objects.with_otype("order").filter(lambda o: o.values("status").all(lambda v: v == "open"))
    ) == ["o2"]


def test_a_filter_takes_further_steps(query):
    orders = query.objects().with_otype("order")
    assert ids(orders.filter(lambda o: o.events().at_least(2))) == ["o1", "o2"]
    assert ids(query.objects().filter(lambda o: o.events().exactly(3))) == ["i1"]
    assert ids(query.objects().filter(lambda o: o.events().at_most(0))) == ["i2"]
    assert ids(query.objects().without(lambda o: o.events())) == ["i2"]
    # A filter inside another one reads the record of the outer one.
    ships = query.events().with_activity("ship")
    paid = ships.with_(
        lambda s: s.objects().events().with_activity("pay").filter(lambda p: p.time() < s.time())
    )
    assert ids(paid) == ["s1"]
    soon = ships.with_(
        lambda s: s.objects().events().after(s.time()).before(s.time() + timedelta(hours=2))
    )
    assert ids(soon) == ["s2"]


def test_short_forms_filter(query):
    events, objects = query.events(), query.objects()
    assert ids(events.with_activities(["count", "weigh"])) == ["c1", "w1"]
    assert ids(events.with_ids(id for id in ("p1", "p2", "x"))) == ["p1", "p2"]
    assert ids(events.during(at(6), at(8))) == ["s1", "s2"]
    assert ids(events.before(at(6)).after(at(0))) == ["p1"]
    assert ids(objects.with_otypes([])) == []


def test_reachable_repeats_a_path(query):
    order = query.objects().with_id("o1")
    assert ids(order.reachable(1, lambda o: o.targets())) == ["i1"]
    assert ids(order.reachable(None, lambda o: o.targets_via("contains"))) == ["i1", "i2"]


def test_traces_lead_to_events_and_pairs(query):
    orders = query.objects().with_otype("order")
    traces = orders.traces()
    assert (ids(traces.first()), ids(traces.last())) == (["p1", "s2"], ["p2", "s1"])
    assert (ids(traces.nth(1)), ids(traces.nth(2))) == (["p2", "s1"], [])
    pairs = traces.pairs()
    assert (ids(pairs.sources()), ids(pairs.targets())) == (["p1", "s2"], ["p2", "s1"])
    slow = pairs.filter(lambda p: p.target().time() > p.source().time() + timedelta(hours=2))
    (row,) = slow.bind("step").collect().to_dicts()
    assert row == {
        "step.object.id": "o1",
        "step.object.otype": "order",
        "step.source.id": "p1",
        "step.source.activity": "pay",
        "step.source.time": at(1),
        "step.target.id": "s1",
        "step.target.activity": "ship",
        "step.target.time": at(6),
    }
    # The events of a pair have all properties and steps of an event.
    cheap = pairs.filter(lambda p: p.target().value("amount") < 100)
    assert ids(cheap.targets()) == ["p2"]
    shared = pairs.filter(lambda p: p.target().objects().exactly(2))
    assert ids(shared.targets()) == ["s1"]
    # A pair leads back to its own object, and its event to all of them.
    assert (ids(shared.objects()), ids(shared.targets().objects())) == (["o1"], ["i1", "o1"])
    open_ = pairs.filter(lambda p: p.object().value_at("status", p.source().time()) == "open")
    assert ids(open_.objects().traces().last()) == ["s1"]


def test_a_condition_reads_an_event_of_a_trace(query):
    objects = query.objects()
    assert ids(objects.filter(lambda o: o.trace().last().activity() == "ship")) == ["o1"]
    # i2 has no event, so whether its last one differs is unknown.
    other = objects.filter(lambda o: o.trace().last().activity() != "ship")
    assert ids(other) == ["i1", "o2"]
    # Only this comparison is unknown, not the rest of the condition.
    kept = objects.filter(
        lambda o: (o.otype() != "order") | (o.trace().last().activity() == "pay")
    )
    assert ids(kept) == ["i1", "i2", "o2"]
    large = objects.filter(lambda o: o.trace().first().value("amount") > 100)
    assert ids(large) == ["o1"]
    quick = objects.filter(
        lambda o: o.trace().nth(1).time() - timedelta(hours=2) < o.trace().first().time()
    )
    assert ids(quick) == ["o2"]
    status = objects.filter(lambda o: o.value_at("status", o.trace().last().time()) == "shipped")
    assert ids(status) == ["o1"]
    # It can be counted and leads on, as every set does.
    assert ids(objects.without(lambda o: o.trace().last())) == ["i2"]
    assert ids(objects.filter(lambda o: o.trace().last().with_id("p2").exists())) == ["o2"]
    assert ids(objects.with_(lambda o: o.trace().first().objects().with_otype("item"))) == ["i1"]


def test_a_filtered_trace_only_has_the_events_that_are_left(query):
    trace = query.objects().with_id("i1").traces()
    left = trace.filter(lambda e: e.activity() != "count")
    assert (ids(left.first()), ids(left.nth(1)), ids(left.last())) == (["s1"], ["w1"], ["w1"])
    assert (ids(left.pairs().sources()), ids(left.pairs().targets())) == (["s1"], ["w1"])
    slow = left.pairs().filter(lambda p: p.target().time() > p.source().time() + timedelta(hours=3))
    assert ids(slow.targets()) == ["w1"]
    # The object of a tested link has a single trace as well.
    links = query.events().with_id("s1").links()
    counted = links.filter(lambda l: l.object().trace().last().with_id("w1").exists())
    assert ids(counted.objects()) == ["i1"]
    # Every filter leaves less, and the trace before it stays the same.
    assert ids(left.filter(lambda e: e.time() < at(10)).last()) == ["s1"]
    assert ids(trace.last()) == ["w1"]
    # The condition can read the records around it.
    before = query.events().with_(
        lambda e: e.objects().traces().filter(lambda f: f.time() < e.time()).last().with_id("c1")
    )
    assert ids(before) == ["w1"]
    with pytest.raises(TypeError, match=r"must return Condition.*exists\(\)"):
        trace.filter(lambda e: e.objects())


def test_a_trace_can_be_cut_at_a_time(query):
    trace = query.objects().with_id("i1").traces()
    time = dict(query.events().collect().select("id", "time").iter_rows())
    assert ids(trace.before(time["w1"]).last()) == ["c1"]
    assert ids(trace.after(time["s1"]).first()) == ["c1"]
    during = trace.during(time["s1"], time["w1"])
    assert (ids(during.first()), ids(during.last())) == (["s1"], ["c1"])
    before = query.events().with_(
        lambda e: e.objects().traces().before(e.time()).last().with_id("c1")
    )
    assert ids(before) == ["w1"]


def test_a_tested_link_or_relation_has_records_of_its_own(query):
    links = query.events().links()
    of_items = links.filter(lambda l: l.object().otype() == "item")
    assert ids(of_items.events()) == ids(query.objects().with_otype("item").events())
    paid = links.filter(lambda l: l.event().activity() == "pay")
    assert ids(paid.objects()) == ids(query.events().with_activity("pay").objects())
    relations = query.objects().relations(Direction.Outgoing)
    contents = relations.filter(
        lambda r: (r.source().id() == "o1") & (r.target().otype() == "item")
    )
    assert ids(contents.targets()) == ["i1"]


def test_activities_follow_each_other(query):
    objects = query.objects()
    assert ids(objects.filter(lambda o: o.directly_follows("pay", "ship"))) == ["o1"]
    assert ids(objects.filter(lambda o: o.directly_follows("ship", "weigh"))) == []
    assert ids(objects.filter(lambda o: o.eventually_follows("ship", "weigh"))) == ["i1"]


def test_bound_records_are_columns_and_can_be_read(query):
    payment, order = binding.event("payment"), binding.object("order")
    rows = (
        query.events()
        .with_activity("pay")
        .bind(payment.include("amount"))
        .objects()
        .bind(order.include_at("status", payment.time()))
        .events()
        .excluding(payment)
        .after(payment.time())
        .bind("later")
        .collect()
    )
    (row,) = rows.to_dicts()
    assert row == {
        "payment.id": "p1",
        "payment.activity": "pay",
        "payment.time": at(1),
        "payment.amount": 120.0,
        "order.id": "o1",
        "order.otype": "order",
        "order.status": "open",
        "later.id": "s1",
        "later.activity": "ship",
        "later.time": at(6),
    }
    # `include` returned a new name.
    assert "payment.amount" not in query.events().bind(payment).collect()
    again = query.events().bind(payment).objects().events().matching(payment)
    assert len(again.collect()) == 6


def test_a_result_is_a_polars_frame(query):
    rows = query.objects().collect()
    assert isinstance(rows, polars.DataFrame)
    assert (len(rows), rows.columns) == (4, ["id", "otype"])
    empty = query.objects().with_ids([]).collect()
    assert (len(empty), empty.columns) == (0, ["id", "otype"])


def test_polars_is_loaded_with_the_first_result():
    code = "import sys, oceldb; sys.exit('polars' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code]).returncode == 0


def test_what_does_not_fit_the_log_is_a_value_error(query):
    events, objects = query.events(), query.objects()
    for steps, reason in [
        (events.with_activity("payy"), 'unknown activity "payy"'),
        (events.filter(lambda e: e.value("amuont") > 1), 'unknown field "amuont"'),
        (events.filter(lambda e: e.value("size") > 1), "several types, choose one"),
        (events.filter(lambda e: e.activity() == 5), "type string is compared with one of type int"),
        (events.filter(lambda e: e.activity() < "a"), "type string have no order"),
        (events.filter(lambda e: e.value("amount") + timedelta(1) > at(1)), "a time is needed"),
        (objects.filter(lambda o: o.value_at("status", o.id()) == "open"), "a time is needed"),
        (events.bind("a").objects().bind("a"), 'two records are bound as "a"'),
        (events.after(binding.event("a").time()), 'no event was bound as "a"'),
        (objects.filter(lambda o: o.directly_follows("pay", "shp")), 'unknown activity "shp"'),
    ]:
        with pytest.raises(ValueError, match=reason):
            steps.collect()
    with pytest.raises(ValueError, match="time zone"):
        events.before(datetime(2024, 1, 1))
    with pytest.raises(ValueError, match=r"Use last\(\)"):
        objects.traces().nth(-1)


def test_what_the_rust_compiler_rejects_is_a_type_error(query):
    events, objects = query.events(), query.objects()
    for write, reason in [
        (lambda: events.filter(lambda e: e.activity() == "pay" and e.time() < at(1)), "Use `&`"),
        (lambda: events.filter(lambda e: at(0) < e.time() < at(1)), "Use `&`"),
        (lambda: events.filter(lambda e: e.objects()), r"must return Condition.*exists\(\)"),
        (lambda: events.filter(lambda e: True), "must return Condition, not bool"),
        (lambda: events.with_(lambda e: e.objects().exists()), "not Condition.*filter"),
        (lambda: events.filter(lambda e: e.value("amount") == None), "is_null"),  # noqa: E711
        (lambda: events.filter(lambda e: e.activity() == ["pay"]), "a value of type list"),
        (lambda: events.with_activities("pay"), "several values"),
        (lambda: events.exists(), r"ends with collect\(\)"),
        (lambda: events.filter(lambda e: e.objects().collect()), r"ends with exists\(\)"),
        (lambda: events.with_(lambda e: e.objects().bind("a")), "only a query can bind"),
        (lambda: events.bind(binding.object("a")), "kind event, not object"),
        (lambda: objects.excluding(binding.event("a")), "kind object, not event"),
        (lambda: objects.reachable(2, lambda o: o.events()), "must return ObjectSteps"),
        (lambda: objects.reachable(2, lambda o: o), "must return ObjectSteps, not SingleObject"),
        (lambda: objects.traces().pairs().bind(binding.event("a")), "kind pair, not event"),
    ]:
        with pytest.raises(TypeError, match=reason):
            write()


def test_a_single_record_and_several_have_different_methods(query):
    events, objects = query.events(), query.objects()
    relations, pairs = objects.relations(Direction.Outgoing), objects.traces().pairs()
    for write, reason in [
        (lambda: events.filter(lambda e: e.objects().otype() == "x"), r"otype.*several.*filter"),
        (lambda: events.filter(lambda e: events.time() < at(1)), r"single event has time\(\)"),
        (lambda: objects.traces().last().activity(), r"single event has activity\(\)"),
        (lambda: objects.with_(lambda o: o.trace().last().objects().id()), r"single object has id"),
        (lambda: objects.directly_follows("pay", "ship"), "several.*filter"),
        (lambda: events.links().filter(lambda l: l.objects().exists()), r"single link.*object\(\)"),
        (lambda: events.links().object(), r"only a single link.*objects\(\)"),
        (lambda: relations.filter(lambda r: r.targets().exists()), r"relation.*target\(\)"),
        (lambda: pairs.filter(lambda p: p.sources().exists()), r"single pair.*source\(\)"),
        (lambda: pairs.target(), r"only a single pair.*targets\(\)"),
        (lambda: objects.with_(lambda o: o.traces().last()), r"single object.*trace\(\)"),
        (lambda: objects.trace(), r"only a single object.*traces\(\)"),
        (lambda: events.with_(lambda e: e.objects().trace().last()), r"Use traces\(\)"),
        (lambda: events.activty(), "'EventSteps' object has no attribute 'activty'"),
    ]:
        with pytest.raises(AttributeError, match=reason):
            write()


def test_moving_a_time_too_far_reaches_the_end(query):
    far = query.events().filter(lambda e: e.time() + timedelta.max > at(1))
    assert len(far.collect()) == 6
    far = query.events().filter(lambda e: e.time() - timedelta.max > at(1))
    assert len(far.collect()) == 0
    # Several durations are added first.
    back = query.events().filter(lambda e: e.time() + timedelta.max - timedelta.max == e.time())
    assert len(back.collect()) == 6
