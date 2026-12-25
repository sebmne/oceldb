"""The steps of a path. The base methods add one step to the plain path, and
all others are short forms that only call them."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Generic,
    Literal,
    Never,
    Self,
    TypeAlias,
    TypeVar,
    cast,
)

from .. import _oceldb
from .._oceldb import OCEL, Condition, Direction, Path, Scope, Trace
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

if TYPE_CHECKING:
    from polars import DataFrame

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

_Turn: TypeAlias = Literal["next", "later"]
_USE_FILTER = ". A condition belongs into filter()"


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
        if isinstance(self._origin, Scope) and (owner := self._path.owner(self._origin)):
            return owner
        raise TypeError(
            "only the record that a filter tests has properties, not the several records "
            'at the end of a path. Use a filter there, such as `.with_activity("pay")`'
        )

    def _is_tested(self) -> bool:
        return isinstance(self._origin, Scope) and self._path.owner(self._origin) is not None

    def _one(self, name: str, step: Path) -> Path:
        """The step to the one record that a tested one has there."""
        if self._is_tested():
            return step
        raise TypeError(f"only a filter tests a single {self._kind}. Use {name}s() for several")

    def _several(self, name: str, step: Path) -> Path:
        """The step from a set of records to all that they have there."""
        if not self._is_tested():
            return step
        raise TypeError(f"a filter tests a single {self._kind}. Use {name}() for its {name}")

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
        return self._then(self._path.keep(scope, _expect_condition(condition(tested))))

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

    def collect(self) -> DataFrame:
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
        return self.filter(lambda v: expect(Steps, path(v), _USE_FILTER).exists())

    def without(self, path: Callable[[V], AnyPath]) -> Self:
        """Keep the records from which the path leads nowhere."""
        return self.filter(lambda v: expect(Steps, path(v), _USE_FILTER).exactly(0))


AnyPath: TypeAlias = Steps[Scope, Any, Any]


def _expect_condition(found: object) -> Condition:
    hint = ". End the path with exists() or a count" if isinstance(found, Steps) else ""
    return expect(Condition, found, hint)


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

    def during(self, start: Time, end: Time) -> Self:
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

    def traces(self) -> Traces[O]:
        """Turn to the traces of these objects, one for each of them.

        The trace of an object is the sequence of its events in the order of
        the log. Each event occurs once, however many links it has to the object.
        """
        return Traces(self._origin, self._several("trace", self._path), Trace())

    def trace(self: ObjectSteps[Scope]) -> Traces[Scope]:
        """The trace of the tested object, see :meth:`traces`."""
        return Traces(self._origin, self._one("trace", self._path), Trace())

    def reachable(
        self, max_depth: int | None, step: Callable[[ObjectSteps[Scope]], ObjectSteps[Scope]]
    ) -> Self:
        """Go to the objects that 1 to ``max_depth`` repetitions of a path reach.

        ``None`` repeats it until nothing new is found::

            shipments.reachable(None, lambda o: o.targets_via("contains"))

        The filters of the path apply to every repetition. A start is only part
        of the result if a cycle leads back to it, or if another start reaches it.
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

    def directly_follows(self, source: str, target: str) -> Condition:
        """Require an event of activity ``source`` with one of ``target`` directly after it.

        This is a condition, so it belongs into ``filter``::

            orders.filter(lambda o: o.directly_follows("confirm", "pay"))
        """
        return self._follows("next", source, target)

    def eventually_follows(self, source: str, target: str) -> Condition:
        """Require an event of activity ``source`` with one of ``target`` anywhere after it.

        Events with the same time count in the order of the log.
        """
        return self._follows("later", source, target)

    def _follows(self, turn: _Turn, source: str, target: str) -> Condition:
        self._whose()  # Only a single object has one trace.
        sources = self.links().filter(lambda link: link.event().activity() == source)
        return sources._turn(turn).events().with_activity(target).exists()


class LinkSteps(QualifiedSteps[O, "LinkSteps[Scope]", LinkBinding], LinkRecord):
    """Steps that lead to links between events and objects."""

    _kind = "link"

    def events(self) -> EventSteps[O]:
        """Go to the events of these links."""
        return EventSteps(self._origin, self._several("event", self._path.image("event")))

    def objects(self) -> ObjectSteps[O]:
        """Go to the objects of these links."""
        return ObjectSteps(self._origin, self._several("object", self._path.image("object")))

    def event(self: LinkSteps[Scope]) -> EventSteps[Scope]:
        """The event of the tested link, with its properties."""
        return EventSteps(self._origin, self._one("event", self._path.image("event")))

    def object(self: LinkSteps[Scope]) -> ObjectSteps[Scope]:
        """The object of the tested link, with its properties."""
        return ObjectSteps(self._origin, self._one("object", self._path.image("object")))

    def _turn(self, turn: _Turn) -> Self:
        """Go to the links of the same objects at the next event, or at all later ones."""
        return self._then(self._path.turn(turn))


class RelationSteps(QualifiedSteps[O, "RelationSteps[Scope]", RelationBinding], RelationRecord):
    """Steps that lead to directed relations between objects."""

    _kind = "relation"

    def sources(self) -> ObjectSteps[O]:
        """Go to the sources of these relations."""
        return ObjectSteps(self._origin, self._several("source", self._path.image("source")))

    def targets(self) -> ObjectSteps[O]:
        """Go to the targets of these relations."""
        return ObjectSteps(self._origin, self._several("target", self._path.image("target")))

    def source(self: RelationSteps[Scope]) -> ObjectSteps[Scope]:
        """The source of the tested relation, with its properties."""
        return ObjectSteps(self._origin, self._one("source", self._path.image("source")))

    def target(self: RelationSteps[Scope]) -> ObjectSteps[Scope]:
        """The target of the tested relation, with its properties."""
        return ObjectSteps(self._origin, self._one("target", self._path.image("target")))


class Traces(Generic[O]):
    """The traces of objects, one for each object."""

    def __init__(self, origin: O, objects: Path, events: Trace) -> None:
        self._origin: O = origin
        self._objects = objects
        self._events = events

    def filter(self, condition: Callable[[EventSteps[Scope]], Condition]) -> Self:
        """Keep the events of each trace for which the condition is true.

        All steps then only see the events that are left. These are the waits
        from each arrival to the start that comes next, whatever is between::

            orders.traces().filter(
                lambda e: e.activity().is_in(["arrive", "start"])
            ).pairs().filter(
                lambda p: (p.source().activity() == "arrive")
                & (p.target().activity() == "start")
            )
        """
        scope = Scope()
        found = _expect_condition(condition(EventSteps(scope, Path("event"))))
        return type(self)(self._origin, self._objects, self._events.keep(scope, found))

    def before(self, time: Time) -> Self:
        """Keep the events of each trace before this time, which is excluded.

        This is the last event of each order before a payment::

            payments.with_(lambda e: e.objects().traces().before(e.time()).last())
        """
        return self.filter(lambda e: e.time() < time)

    def after(self, time: Time) -> Self:
        """Keep the events of each trace after this time, which is excluded."""
        return self.filter(lambda e: e.time() > time)

    def during(self, start: Time, end: Time) -> Self:
        """Keep the events of each trace from ``start`` on and before ``end``."""
        return self.filter(lambda e: (e.time() >= start) & (e.time() < end))

    def first(self) -> EventSteps[O]:
        """Go to the first event of each trace."""
        return self.nth(0)

    def last(self) -> EventSteps[O]:
        """Go to the last event of each trace."""
        return EventSteps(self._origin, self._objects.last(self._events))

    def nth(self, n: int) -> EventSteps[O]:
        """Go to the event at this place of each trace. The first one is at 0.

        A trace that is too short leads to no event.
        """
        if n < 0:
            raise ValueError("a place in a trace is not negative. Use last() for the last event")
        return EventSteps(self._origin, self._objects.nth(n, self._events))

    def pairs(self) -> PairSteps[O]:
        """Go to all pairs of events that follow each other directly in the trace.

        The same two events are a pair for each object that goes from one to
        the other::

            orders.traces().pairs().filter(
                lambda p: p.target().time() > p.source().time() + timedelta(days=2)
            )
        """
        return PairSteps(self._origin, self._objects.pairs(self._events))


class PairSteps(Steps[O, "PairSteps[Scope]", Never]):
    """Steps that lead to pairs of events that follow each other directly."""

    _kind = "pair"

    def objects(self) -> ObjectSteps[O]:
        """Go to the object of each pair, whose trace contains it."""
        return ObjectSteps(self._origin, self._several("object", self._path.at("object")))

    def sources(self) -> EventSteps[O]:
        """Go to the first event of each pair."""
        return EventSteps(self._origin, self._several("source", self._path.at("source")))

    def targets(self) -> EventSteps[O]:
        """Go to the second event of each pair."""
        return EventSteps(self._origin, self._several("target", self._path.at("target")))

    def object(self: PairSteps[Scope]) -> ObjectSteps[Scope]:
        """The object of the tested pair, with its properties."""
        return ObjectSteps(self._origin, self._one("object", self._path.at("object")))

    def source(self: PairSteps[Scope]) -> EventSteps[Scope]:
        """The first event of the tested pair, with its properties."""
        return EventSteps(self._origin, self._one("source", self._path.at("source")))

    def target(self: PairSteps[Scope]) -> EventSteps[Scope]:
        """The second event of the tested pair, with its properties."""
        return EventSteps(self._origin, self._one("target", self._path.at("target")))
