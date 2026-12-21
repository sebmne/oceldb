"""The bindings against a small log. The rules are tested in Rust."""

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest
from oceldb import (
    OCEL,
    Direction,
    DirectlyFollowsMiner,
    InductiveMiner,
    Involvements,
    ProcessTree,
    RejectedError,
)

UTC = timezone.utc


def at(minute: int) -> datetime:
    return datetime(2024, 1, 9, 15, minute, tzinfo=UTC)


def attribute(name, data_type):
    return {"name": name, "type": data_type}


LOG = {
    "objectTypes": [
        {"name": "order", "attributes": [attribute("status", "string")]},
        {"name": "item", "attributes": []},
    ],
    "eventTypes": [
        {"name": "open", "attributes": []},
        {
            "name": "pay",
            "attributes": [
                attribute("amount", "float"),
                attribute("count", "integer"),
                attribute("ok", "boolean"),
                attribute("due", "time"),
                attribute("note", "string"),
            ],
        },
    ],
    "objects": [
        {
            "id": "o1",
            "type": "order",
            "attributes": [
                {"name": "status", "time": "1970-01-01T00:00:00Z", "value": "open"},
                {"name": "status", "time": "2024-01-09T15:02:00Z", "value": "paid"},
            ],
            "relationships": [{"objectId": "i1", "qualifier": "contains"}],
        },
        {"id": "i1", "type": "item"},
    ],
    "events": [
        {
            "id": "e2",
            "type": "pay",
            "time": "2024-01-09T15:02:00.000001Z",
            "attributes": [
                {"name": "amount", "value": 9.5},
                {"name": "count", "value": 3},
                {"name": "ok", "value": True},
                {"name": "due", "value": "1969-12-31T23:59:59Z"},
            ],
            "relationships": [
                {"objectId": "o1", "qualifier": "order"},
                {"objectId": "i1"},
            ],
        },
        {"id": "e1", "type": "open", "time": "2024-01-09T15:01:00Z"},
    ],
}


@pytest.fixture
def path(tmp_path):
    path = tmp_path / "log.json"
    path.write_text(json.dumps(LOG))
    return path


@pytest.fixture
def ocel(path):
    return OCEL.read(path)


def test_a_log_lists_its_records_and_types(ocel):
    assert [e.id() for e in ocel.events()] == ["e1", "e2"]
    assert [o.id() for o in ocel.objects()] == ["o1", "i1"]
    assert [a.name() for a in ocel.activities()] == ["open", "pay"]
    assert [t.name() for t in ocel.otypes()] == ["order", "item"]
    events = ocel.events()
    assert len(events) == len(list(events)) == len(list(events)) == 2
    assert [e.id() for e in ocel.activity("pay").events()] == ["e2"]
    assert [o.id() for o in ocel.otype("item").objects()] == ["i1"]


def test_an_unknown_id_or_name_is_none(ocel):
    assert ocel.event("o1") is None
    assert ocel.object("e1") is None
    assert ocel.activity("order") is None
    assert ocel.otype("pay") is None
    assert ocel.otype("order").field("amount") is None


def test_an_event_has_values_of_every_type(ocel):
    pay = ocel.event("e2")
    assert (pay.id(), pay.index(), pay.activity().name()) == ("e2", 1, "pay")
    assert pay.time() == at(2) + timedelta(microseconds=1)
    assert pay.time().tzinfo is UTC
    due = datetime(1969, 12, 31, 23, 59, 59, tzinfo=UTC)
    values = {"amount": 9.5, "count": 3, "ok": True, "due": due}
    assert pay.values() == values
    assert pay.value("ok") is True
    assert pay.value("note") is None
    with pytest.raises(KeyError, match="amuont"):
        pay.value("amuont")
    fields = [(f.name(), f.data_type()) for f in pay.activity().fields()]
    assert fields[:2] == [("amount", "float"), ("count", "integer")]


def test_an_objects_values_depend_on_the_time(ocel):
    order = ocel.object("o1")
    assert order.otype().name() == "order"
    assert order.history("status") == [(None, "open"), (at(2), "paid")]
    assert order.value_at("status", at(1)) == "open"
    assert order.values_at(at(2)) == {"status": "paid"}
    # The same instant in another time zone.
    elsewhere = at(2).astimezone(timezone(timedelta(hours=5)))
    assert order.value_at("status", elsewhere) == "paid"
    assert order.value_at("status", datetime.min.replace(tzinfo=UTC)) == "open"
    for read in (order.history, lambda name: order.value_at(name, at(1))):
        with pytest.raises(KeyError):
            read("amount")
    with pytest.raises(ValueError, match="time zone"):
        order.values_at(datetime(2024, 1, 9))


def test_links_and_relations_lead_to_both_ends(ocel):
    pay, order, item = ocel.event("e2"), ocel.object("o1"), ocel.object("i1")
    links = [(k.event(), k.object(), k.qualifier()) for k in pay.links()]
    assert links == [(pay, order, "order"), (pay, item, None)]
    assert [k.event() for k in item.links()] == [pay]
    (relation,) = order.relations(Direction.Outgoing)
    assert (relation.source(), relation.target()) == (order, item)
    assert relation.qualifier() == "contains"
    assert order.relations(Direction.Incoming) == []
    assert len(item.relations(Direction.Incoming)) == 1


def test_records_are_equal_by_identity(ocel, path):
    pay = ocel.event("e2")
    assert pay == ocel.event("e2") != ocel.event("e1")
    assert len({pay, ocel.event("e2"), ocel.object("o1"), ocel.object("o1")}) == 2
    assert pay.activity() == ocel.activity("pay")
    assert pay != "e2"
    assert pay != OCEL.read(path).event("e2"), "a record of another log"


def test_records_outlive_the_log(path):
    event = next(iter(OCEL.read(path).events()))
    assert event.id() == "e1"


def test_everything_prints(ocel, monkeypatch):
    assert str(ocel).startswith("OCEL: 2 events, 2 objects\nactivities: 2\n┌")
    monkeypatch.setenv("COLUMNS", "200")
    assert "(o1, order): order, (i1, item)" in str(ocel.events())
    monkeypatch.setenv("COLUMNS", "60")
    assert max(map(len, repr(ocel.events()).splitlines())) <= 60
    monkeypatch.setenv("COLUMNS", "1000000")
    assert str(ocel.activity("pay").events()).startswith("events: 1\n")
    assert ocel.otypes()._repr_html_().startswith("<pre")
    time = "2024-01-09T15:02:00.000001Z"
    assert repr(ocel.event("e2")) == f'Event("e2", activity="pay", time={time})'
    assert repr(ocel.object("o1")) == 'Object("o1", otype="order")'
    link = ocel.event("e2").links()[1]
    assert repr(link) == 'Link("e2", "i1", qualifier=None)'


def test_a_file_keeps_its_names_out_of_the_html(tmp_path):
    path = tmp_path / "log.xes"
    name = "&lt;script&gt; &amp;"
    case = f'<string key="concept:name" value="{name}"/>'
    path.write_text(f"<log><trace>{case}</trace></log>")
    ocel = OCEL.read(path)
    assert ocel.object("<script> &") is not None
    html = ocel.objects()._repr_html_()
    assert "&lt;script> &amp;" in html and "<script" not in html


def test_an_importer_has_options_and_a_report(tmp_path):
    path = tmp_path / "log.xes"
    path.write_text("<log><trace/></log>")
    importer = OCEL.importer().memory_limit(1 << 20).epoch_is_initial(False)
    ocel, report = importer.case_type("loan").import_(path)
    assert [t.name() for t in ocel.otypes()] == ["loan"]
    (warning,) = report.warnings()
    assert (warning.issue, warning.count) == ("generated-id", 1)
    assert "loan:1" in warning.examples[0]
    assert (report.count("generated-id"), report.count("time")) == (1, 0)
    # Options return a new importer.
    ocel, _ = importer.import_(path)
    assert [t.name() for t in ocel.otypes()] == ["case"]


def test_a_log_is_kept_and_exported(path, tmp_path):
    store, target = tmp_path / "log.oceldb", tmp_path / "log.sqlite"
    OCEL.importer().import_to(path, store)
    OCEL.open(str(store)).export(target)
    assert OCEL.read(target).event("e2").value("amount") == 9.5


def test_a_directly_follows_graph_leads_back_to_the_log(tmp_path):
    def weigh(id, minute, container):
        objects = [{"objectId": "f1"}, {"objectId": container}]
        time = at(minute).isoformat()
        return {"id": id, "type": "weigh", "time": time, "relationships": objects}

    log = {
        "objectTypes": [{"name": n, "attributes": []} for n in ("fork", "box")],
        "eventTypes": [{"name": "weigh", "attributes": []}],
        "objects": [
            {"id": "f1", "type": "fork"},
            {"id": "b1", "type": "box"},
            {"id": "b2", "type": "box"},
        ],
        "events": [weigh("e1", 1, "b1"), weigh("e2", 4, "b2")],
    }
    path = tmp_path / "log.json"
    path.write_text(json.dumps(log))
    ocel = OCEL.read(path)
    dfg = DirectlyFollowsMiner().mine(ocel)
    (edge,) = dfg.edges()
    assert edge.otype() == "fork"
    assert edge.source() == edge.target() == "weigh"
    assert len(ocel.activity(edge.source()).events()) == 2
    assert edge.count() == 1
    assert edge.mean_duration() == edge.min_duration() == timedelta(minutes=3)
    assert repr(edge) == 'Edge("weigh", "weigh", otype="fork", count=1)'
    fork, box = dfg.pairs()
    assert (fork.activity(), box.otype()) == ("weigh", "box")
    assert (fork.involvement().participations(), fork.starts(), fork.ends()) == (2, 1, 1)
    assert (fork.involvement().divergent_events(), box.involvement().divergent_events()) == (1, 0)
    assert (box.involvement().related_events(), box.involvement().deficient_events()) == (2, 0)
    assert not box.involvement().is_convergent()
    assert fork.involvement().is_divergent()
    assert dfg.without_divergence().edges() == []
    assert len(dfg.without_rare_edges(0.5).edges()) == 1
    assert str(dfg).startswith("edges: 1\n")
    assert dfg == DirectlyFollowsMiner().mine(OCEL.read(path))

    tree = ProcessTree.looping(ProcessTree.activity("weigh"), ProcessTree.tau()).annotate(Involvements(ocel))
    body, redo = tree.children()
    assert (tree.kind(), body.leaf().activity(), redo.leaf().is_silent()) == ("loop", "weigh", True)
    assert [(t, of.is_divergent()) for t, of in body.leaf().types()] == [("box", False), ("fork", True)]
    assert repr(tree).startswith("↺(weigh, τ)\ntypes: 2\n")
    assert dfg.involvements() == Involvements(ocel)
    assert [(t, a) for t, a, _ in Involvements(ocel)] == [("fork", "weigh"), ("box", "weigh")]
    assert Involvements(ocel).get("box", "weigh") == box.involvement()
    assert Involvements(ocel).get("box", "nothing") is None
    assert dfg.to_dot().startswith("digraph DFG {")
    assert "<svg" in dfg._repr_html_() or "<pre" in dfg._repr_html_()
    mined = InductiveMiner().mine(ocel)
    assert InductiveMiner().noise_threshold(0.2).mine(ocel) == mined
    assert InductiveMiner().noise_threshold(0.2) != InductiveMiner()
    miner = InductiveMiner().divergence_threshold(0.5).resources(["truck"])
    assert miner.divergence() == 0.5
    assert miner.resource_types() == ["truck"]
    assert InductiveMiner().resource_types() is None
    assert repr(miner) == 'InductiveMiner().divergence_threshold(0.5).resources(["truck"])'
    assert "<b>weigh</b>" in mined.to_dot()
    assert (mined.kind(), mined.leaf().activity()) == ("leaf", "weigh")
    assert mined.leaf().types() == body.leaf().types()


def test_process_trees_are_in_normal_form():
    a, b, c = (ProcessTree.activity(n) for n in "abc")
    tree = ProcessTree.sequence([a, ProcessTree.sequence([b, ProcessTree.choice([c, a])])])
    assert tree.notation() == "→(a, b, ×(a, c))"
    assert tree == ProcessTree.sequence([a, b, ProcessTree.choice([a, c])])
    assert len({tree, ProcessTree.sequence([a, b, ProcessTree.choice([a, c])])}) == 1
    assert [n.kind() for n in tree.children()] == ["leaf", "leaf", "choice"]
    assert a.children() == [] and a.leaf().types() == []
    tau = ProcessTree.tau().leaf()
    assert tau is not None and tau.activity() is None and tau.is_silent()
    skip = ProcessTree.choice([ProcessTree.skip(["b"]), ProcessTree.skip(["a"])])
    assert [t for t, _ in skip.leaf().types()] == ["a", "b"]
    assert a.leaf().arc("order") is None
    with pytest.raises(ValueError, match="at least two children, not 1"):
        ProcessTree.choice([a])


def test_errors_have_python_types(tmp_path):
    with pytest.raises(FileNotFoundError):
        OCEL.read(tmp_path / "missing.json")
    with pytest.raises(OSError):
        OCEL.open(tmp_path / "missing.oceldb")
    with pytest.raises(ValueError, match="unknown log format"):
        OCEL.read(tmp_path / "log.csv")
    path = tmp_path / "broken.json"
    path.write_text("{")
    with pytest.raises(RejectedError) as caught:
        OCEL.read(path)
    assert caught.value.issue == "syntax"
    assert str(caught.value) == f"syntax: {caught.value.detail}"


def test_a_time_that_datetime_cannot_hold_is_an_error(tmp_path):
    log = {**LOG, "events": [{"id": "e", "type": "open", "time": "+12000-01-01T00:00:00Z"}]}
    path = tmp_path / "log.json"
    path.write_text(json.dumps(log))
    event = OCEL.read(path).event("e")
    assert "+12000-01-01" in repr(event)
    with pytest.raises(OverflowError):
        event.time()


def test_the_type_hints_match_the_module(tmp_path):
    # The compiled module inside of the package, which is an internal.
    (tmp_path / "allow").write_text("oceldb.oceldb")
    allow = ["--allowlist", tmp_path / "allow"]
    command = [sys.executable, "-m", "mypy.stubtest", "oceldb", *allow]
    result = subprocess.run(command, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
