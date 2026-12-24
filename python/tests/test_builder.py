from datetime import datetime, timedelta, timezone

import pytest
from oceldb import OCEL, BuildError

TIME = datetime(2024, 1, 1, tzinfo=timezone.utc)


def test_a_built_log_has_all_records(tmp_path):
    builder = (
        OCEL.builder()
        .memory_limit(1 << 20)
        .activity("cancel")
        .otype("invoice")
        .event_field("pay", "amount", "float")
        .event_field("pay", "cash", "boolean")
        .object_field("order", "status", "string")
        .object_field("order", "due", "time")
        .event("e1", "pay", TIME)
        .object("o1", "order")
        .object("i1", "item")
        .link("e1", "o1", "for")
        .link("e1", "i1")
        .relation("o1", "i1", "contains")
        .event_value("e1", "amount", 120.0)
        .event_value("e1", "cash", True)
        .object_value("o1", "status", None, "open")
        .object_value("o1", "status", TIME, "paid")
        .object_value("o1", "due", None, TIME + timedelta(days=1))
    )
    ocel = builder.write(tmp_path / "log")
    assert [a.name() for a in ocel.activities()] == ["cancel", "pay"]
    assert ocel.event("e1").values() == {"amount": 120.0, "cash": True}
    assert [link.qualifier() for link in ocel.event("e1").links()] in (["for", None], [None, "for"])
    assert ocel.object("o1").history("status") == [(None, "open"), (TIME, "paid")]
    assert len(OCEL.open(tmp_path / "log").objects()) == 2


def test_calls_can_stand_on_their_own():
    builder = OCEL.builder()
    for n in range(3):
        builder.event(f"e{n}", "a", TIME)
    assert len(builder.build().events()) == 3


def test_mistakes():
    with pytest.raises(BuildError, match='unknown ID "x"'):
        OCEL.builder().event("e", "a", TIME).link("e", "x").build()
    with pytest.raises(BuildError, match="wrong type"):
        builder = OCEL.builder().event_field("a", "n", "float").event("e", "a", TIME)
        builder.event_value("e", "n", 1).build()
    with pytest.raises(ValueError, match="unknown data type"):
        OCEL.builder().event_field("a", "n", "double")
    with pytest.raises(TypeError, match="value of type list"):
        OCEL.builder().event_value("e", "n", [])
    with pytest.raises(ValueError, match="time zone"):
        OCEL.builder().event("e", "a", datetime(2024, 1, 1))
    builder = OCEL.builder()
    builder.build()
    with pytest.raises(ValueError, match="has built its log already"):
        builder.object("o", "order")
