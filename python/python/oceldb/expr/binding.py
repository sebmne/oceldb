"""Name the records that ``bind`` keeps.

A text such as ``"payment"`` is enough to add the columns of a record to the
result. To read its properties in later filters as well, create the name
first::

    payment = binding.event("payment")
    paid = Query(ocel).events().with_activity("pay").bind(payment)
    later = paid.objects().events().after(payment.time())
"""

from typing import ClassVar, Self

from .. import _oceldb
from .._oceldb import Scalar
from ._property import EventRecord, LinkRecord, ObjectRecord, Record, RelationRecord, Time, Whose
from .field import Field, Selector, _selector


class Binding(Record):
    """A name for a kept record, with the fields to add as columns."""

    _kind: ClassVar[str]

    def __init__(self, name: str) -> None:
        self._name = name
        self._included: list[tuple[Selector, Scalar | None]] = []

    def _whose(self) -> Whose:
        return (self._name, self._kind)

    def _and(self, field: Field, time: Scalar | None) -> Self:
        binding = type(self)(self._name)
        binding._included = [*self._included, (_selector(field), time)]
        return binding


class EventBinding(Binding, EventRecord):
    _kind = "event"

    def include(self, field: Field) -> Self:
        """Add the value of the event as a column."""
        return self._and(field, None)


class ObjectBinding(Binding, ObjectRecord):
    _kind = "object"

    def include_at(self, field: Field, time: Time) -> Self:
        """Add the value of the object at a time as a column."""
        return self._and(field, _oceldb.literal(time))


class LinkBinding(Binding, LinkRecord):
    _kind = "link"


class RelationBinding(Binding, RelationRecord):
    _kind = "relation"


def event(name: str) -> EventBinding:
    """Name an event."""
    return EventBinding(name)


def object(name: str) -> ObjectBinding:
    """Name an object."""
    return ObjectBinding(name)


def link(name: str) -> LinkBinding:
    """Name a link."""
    return LinkBinding(name)


def relation(name: str) -> RelationBinding:
    """Name a relation."""
    return RelationBinding(name)
