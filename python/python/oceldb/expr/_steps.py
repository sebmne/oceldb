"""The steps of a path. The base methods add one step to the plain path, and
all others are short forms that only call them."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import datetime
from typing import Any, ClassVar, Generic, Self, TypeAlias, TypeVar, cast

from .. import _oceldb
from .._oceldb import OCEL, Condition, Direction, Path, RecordBatch, Scope
from ._property import (
    EventRecord,
    Identified,
    LinkRecord,
    ObjectRecord,
    Qualified,
    Record,
    RelationRecord,
    Time,
    Whose,
    expect,
)
from .binding import Binding, EventBinding, LinkBinding, ObjectBinding, RelationBinding

class Left:
    """The records that the rules before have left. A rule of a filter starts here."""

    def events(self) -> EventSteps[Left]:
        """Start at the events that are left."""
        return EventSteps(self, Path("event"))

    def objects(self) -> ObjectSteps[Left]:
        """Start at the objects that are left."""
        return ObjectSteps(self, Path("object"))


O = TypeVar("O", OCEL, Left, Scope)
"""Where the path starts: at a log, at what a filter has left, or at the tested
record of a condition."""
V = TypeVar("V")
"""The tested record that a function receives."""
B = TypeVar("B", bound=Binding)
"""The names that such records can be bound to."""


class Steps(Record, Generic[O, V, B]):
    """The records that a path reaches from its start.

    A record occurs once, however many ways lead to it. Every method returns
    new steps and leaves these unchanged, so several paths can continue from
    the same place.
    """

    _kind: ClassVar[str]

    def __init__(self, origin: O, path: Path) -> None:
        self._origin: O = origin
        self._path = path

    def _then(self, path: Path) -> Self:
        return type(self)(self._origin, path)

    def _whose(self) -> Whose:
        if isinstance(self._origin, Scope) and self._path.is_start():
            return self._origin
        raise TypeError(
            "only the record that a filter tests has properties, not the several records "
            'at the end of a path. Use a filter there, such as `.with_activity("pay")`'
        )

    def _named(self, binding: B) -> B:
        if binding._kind != self._kind:
            raise TypeError(f"expected a binding of kind {self._kind}, not {binding._kind}")
        return binding

    # ----- Base methods -----

    def filter(self, condition: Callable[[V], Condition]) -> Self:
        """Keep the records for which the condition is true.

        The function receives the tested record. It can compare its properties
        and take further steps from it::

            events.filter(lambda e: (e.activity() == "pay") & (e.value("amount") > 100))
            objects.filter(lambda o: o.events().with_activity("pay").at_least(2))

        A comparison with a missing value is neither true nor false.
        """
        scope = Scope()
        tested: Any = type(self)(cast(Any, scope), Path(self._kind))
        found = condition(tested)
        hint = ". End the path with exists() or a count" if isinstance(found, Steps) else ""
        return self._then(self._path.keep(scope, expect(Condition, found, hint)))

    def bind(self, binding: str | B) -> Self:
        """Keep these records in the result, and for later filters.

        The result has one row for each combination of the kept records and the
        last one. Pass a name from ``oceldb.expr.binding`` to read the record later.
        """
        if not isinstance(self._origin, OCEL):
            raise TypeError("only a query can bind records, not a filter or a condition")
        if isinstance(binding, str):
            return self._then(self._path.bind(binding, []))
        binding = self._named(binding)
        return self._then(self._path.bind(binding._name, binding._included))

    def collect(self) -> RecordBatch:
        """Run the query and return its records in no particular order.

        Raises ``PlanError`` if a name, a type or a step does not fit the log.
        """
        if not isinstance(self._origin, OCEL):
            raise TypeError(
                "only a query is collected. A path inside a condition ends with "
                "exists() or a count, and a rule of a filter ends with its steps"
            )
        return _oceldb.collect(self._path, self._origin)

    def _count(self, low: int, high: int | None) -> Condition:
        if not isinstance(self._origin, Scope):
            raise TypeError(
                "only a path inside a condition is counted. A query ends with collect(), "
                "and a rule of a filter with its steps"
            )
        return _oceldb.count(self._origin, self._path, low, high)

    def exists(self) -> Condition:
        """Require that the path leads to at least one record."""
        return self._count(1, None)

    def at_least(self, n: int) -> Condition:
        """Require that the path leads to at least ``n`` distinct records."""
        return self._count(n, None)

    def at_most(self, n: int) -> Condition:
        """Require that the path leads to at most ``n`` distinct records."""
        return self._count(0, n)

    def exactly(self, n: int) -> Condition:
        """Require that the path leads to exactly ``n`` distinct records."""
        return self._count(n, n)

    # ----- Short forms -----

    def with_(self, path: Callable[[V], AnyPath]) -> Self:
        """Keep the records from which the path leads to at least one record."""
        return self.filter(lambda v: expect(Steps, path(v)).exists())

    def without(self, path: Callable[[V], AnyPath]) -> Self:
        """Keep the records from which the path leads nowhere."""
        return self.filter(lambda v: expect(Steps, path(v)).exactly(0))


AnyPath: TypeAlias = Steps[Scope, Any, Any]


I = TypeVar("I", bound=Identified)
N = TypeVar("N", EventBinding, ObjectBinding)


class IdentifiedSteps(Steps[O, I, N], Identified):
    def with_id(self, id: str) -> Self:
        """Keep the record with this external ID. An unknown ID matches nothing."""
        return self.filter(lambda v: v.id() == id)

    def with_ids(self, ids: Iterable[str]) -> Self:
        """Keep the records with any of these external IDs."""
        return self.filter(lambda v: v.id().is_in(ids))

    def matching(self, binding: N) -> Self:
        """Keep only the record that ``bind`` kept under this name."""
        return self.filter(lambda v: v.id() == self._named(binding).id())

    def excluding(self, binding: N) -> Self:
        """Exclude the record that ``bind`` kept under this name."""
        return self.filter(lambda v: v.id() != self._named(binding).id())


Q = TypeVar("Q", bound=Qualified)


class QualifiedSteps(Steps[O, Q, B], Qualified):
    def with_qualifier(self, qualifier: str) -> Self:
        """Keep those with this qualifier."""
        return self.filter(lambda v: v.qualifier() == qualifier)

    def with_qualifiers(self, qualifiers: Iterable[str]) -> Self:
        """Keep those with any of these qualifiers. A missing one never matches."""
        return self.filter(lambda v: v.qualifier().is_in(qualifiers))

    def without_qualifier(self) -> Self:
        """Keep those without a qualifier."""
        return self.filter(lambda v: v.qualifier().is_null())


class EventSteps(IdentifiedSteps[O, "EventSteps[Scope]", EventBinding], EventRecord):
    """Steps that lead to events."""

    _kind = "event"

    def links(self) -> LinkSteps[O]:
        """Go to the links of these events."""
        return LinkSteps(self._origin, self._path.preimage("event"))

    # ----- Short forms -----

    def with_activity(self, activity: str) -> Self:
        """Keep the events of this activity, which the log must declare."""
        return self.filter(lambda e: e.activity() == activity)

    def with_activities(self, activities: Iterable[str]) -> Self:
        """Keep the events of any of these activities."""
        return self.filter(lambda e: e.activity().is_in(activities))

    def before(self, time: Time) -> Self:
        """Keep the events before this time, which is excluded."""
        return self.filter(lambda e: e.time() < time)

    def after(self, time: Time) -> Self:
        """Keep the events after this time, which is excluded."""
        return self.filter(lambda e: e.time() > time)

    def during(self, start: datetime, end: datetime) -> Self:
        """Keep the events from ``start`` on and before ``end``."""
        return self.filter(lambda e: (e.time() >= start) & (e.time() < end))

    def objects(self) -> ObjectSteps[O]:
        """Go to the objects linked to these events."""
        return self.links().objects()

    def objects_via(self, qualifier: str) -> ObjectSteps[O]:
        """Go to the objects linked to these events with this qualifier."""
        return self.links().with_qualifier(qualifier).objects()


class ObjectSteps(IdentifiedSteps[O, "ObjectSteps[Scope]", ObjectBinding], ObjectRecord):
    """Steps that lead to objects."""

    _kind = "object"

    def links(self) -> LinkSteps[O]:
        """Go to the links of these objects."""
        return LinkSteps(self._origin, self._path.preimage("object"))

    def relations(self, direction: Direction) -> RelationSteps[O]:
        """Go to the relations that start at these objects or lead to them."""
        end = "source" if direction == Direction.Outgoing else "target"
        return RelationSteps(self._origin, self._path.preimage(end))

    def reachable(
        self, max_depth: int | None, step: Callable[[ObjectSteps[Scope]], ObjectSteps[Scope]]
    ) -> Self:
        """Go to the objects that 1 to ``max_depth`` repetitions of a path reach.

        ``None`` repeats it until nothing new is found::

            shipments.reachable(None, lambda o: o.targets_via("contains"))

        The filters of the path apply to every repetition. A start is only part
        of the result if a cycle leads back to it.
        """
        start = Scope()
        reached = expect(ObjectSteps, step(ObjectSteps(start, Path("object"))))
        return self._then(self._path.repeat(start, reached._origin, reached._path, max_depth))

    # ----- Short forms -----

    def with_otype(self, otype: str) -> Self:
        """Keep the objects of this type, which the log must declare."""
        return self.filter(lambda o: o.otype() == otype)

    def with_otypes(self, otypes: Iterable[str]) -> Self:
        """Keep the objects of any of these types."""
        return self.filter(lambda o: o.otype().is_in(otypes))

    def events(self) -> EventSteps[O]:
        """Go to the events linked to these objects."""
        return self.links().events()

    def events_via(self, qualifier: str) -> EventSteps[O]:
        """Go to the events linked to these objects with this qualifier."""
        return self.links().with_qualifier(qualifier).events()

    def targets(self) -> ObjectSteps[O]:
        """Go to the targets of the outgoing relations."""
        return self.relations(Direction.Outgoing).targets()

    def targets_via(self, qualifier: str) -> ObjectSteps[O]:
        """Go to the targets of the outgoing relations with this qualifier."""
        return self.relations(Direction.Outgoing).with_qualifier(qualifier).targets()

    def sources(self) -> ObjectSteps[O]:
        """Go to the sources of the incoming relations."""
        return self.relations(Direction.Incoming).sources()

    def sources_via(self, qualifier: str) -> ObjectSteps[O]:
        """Go to the sources of the incoming relations with this qualifier."""
        return self.relations(Direction.Incoming).with_qualifier(qualifier).sources()


class LinkSteps(QualifiedSteps[O, "LinkSteps[Scope]", LinkBinding], LinkRecord):
    """Steps that lead to links between events and objects."""

    _kind = "link"

    def events(self) -> EventSteps[O]:
        """Go to the events of these links."""
        return EventSteps(self._origin, self._path.image("event"))

    def objects(self) -> ObjectSteps[O]:
        """Go to the objects of these links."""
        return ObjectSteps(self._origin, self._path.image("object"))


class RelationSteps(QualifiedSteps[O, "RelationSteps[Scope]", RelationBinding], RelationRecord):
    """Steps that lead to directed relations between objects."""

    _kind = "relation"

    def sources(self) -> ObjectSteps[O]:
        """Go to the sources of these relations."""
        return ObjectSteps(self._origin, self._path.image("source"))

    def targets(self) -> ObjectSteps[O]:
        """Go to the targets of these relations."""
        return ObjectSteps(self._origin, self._path.image("target"))
