"""Filters against a small log. What they keep is tested in Rust, so these
tests cover how Python writes the rules and what it says about mistakes."""

from datetime import datetime, timezone

import pytest
from oceldb import OCEL, Filter, PlanError, Query


def at(hour):
    return datetime(2024, 1, 1, hour, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def ocel():
    builder = OCEL.builder()
    for order in ("o1", "o2"):
        builder.object(order, "order").object(f"i{order}", "item")
        builder.event(f"place {order}", "place", at(1)).link(f"place {order}", order)
        builder.link(f"place {order}", f"i{order}")
    return builder.event("pay o1", "pay", at(2)).link("pay o1", "o1").build()


def ids(records):
    return sorted(record.id() for record in records)


def test_rules_apply_one_after_the_other(ocel):
    paid = Filter(ocel).keep(
        lambda log: log.objects().with_(lambda o: o.events().with_activity("pay"))
    )
    assert ids(paid.collect().objects()) == ["o1"]
    assert ids(paid.collect().events()) == ["pay o1", "place o1"]
    # After the first rule no object has a payment.
    none = Filter(ocel).remove_activities(["pay"]).keep(
        lambda log: log.objects().with_(lambda o: o.events().with_activity("pay"))
    )
    assert len(none.collect().objects()) == 0


def test_a_rule_reads_the_last_event_of_an_object(ocel):
    unpaid = Filter(ocel).keep(
        lambda log: log.objects().filter(
            lambda o: (o.otype() != "order") | (o.trace().last().activity() == "place")
        )
    )
    assert ids(unpaid.collect().objects()) == ["io1", "io2", "o2"]


def test_a_filter_does_not_change_the_one_before(ocel):
    every = Filter(ocel)
    every.remove_otypes(["item"])
    assert ids(every.collect().objects()) == ["io1", "io2", "o1", "o2"]


def test_short_forms(ocel):
    assert ids(Filter(ocel).keep_activities(["pay"]).collect().objects()) == ["o1"]
    assert ids(Filter(ocel).keep_otypes(["item"]).collect().objects()) == ["io1", "io2"]
    assert ids(Filter(ocel).remove_otypes(["item"]).collect().objects()) == ["o1", "o2"]
    assert ids(Filter(ocel).keep_otypes(n for n in ["item"]).collect().objects()) == ["io1", "io2"]


def test_a_filter_writes_a_store(ocel, tmp_path):
    written = Filter(ocel).keep_activities(["pay"]).write(tmp_path / "paid")
    assert ids(written.events()) == ids(OCEL.open(tmp_path / "paid").events()) == ["pay o1"]


def test_mistakes(ocel):
    with pytest.raises(PlanError, match="unknown activity \"payy\""):
        Filter(ocel).keep_activities(["payy"]).collect()
    with pytest.raises(PlanError, match="not pairs"):
        Filter(ocel).keep(lambda log: log.objects().traces().pairs()).collect()
    with pytest.raises(TypeError, match="rule of a filter with its steps"):
        Filter(ocel).keep(lambda log: log.events().filter(lambda e: e.links().exists()).exists())
    with pytest.raises(TypeError, match="has to start at the log"):
        Filter(ocel).keep(lambda log: Query(ocel).events())
    with pytest.raises(TypeError, match="only a query can bind"):
        Filter(ocel).keep(lambda log: log.events().bind("e"))
    with pytest.raises(TypeError, match="only a query is collected"):
        Filter(ocel).keep(lambda log: log.events().collect())
