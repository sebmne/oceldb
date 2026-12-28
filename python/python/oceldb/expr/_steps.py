"""The steps of a path. The base methods add one step to the plain path, and
all others are short forms that only call them.

There are two classes for each kind of record. ``EventSteps`` leads to several
events, which have no properties. ``SingleEvent`` is one that a condition can
read, such as the event that a filter tests or the last one of a trace. The
steps from there lead to several records again.
"""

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
from .._oceldb import OCEL, Condition, Direction, Owner, Path, Scope, Trace
from ._property import EventRecord, Identified, ObjectRecord, Qualified, Record, Time, expect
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
S = TypeVar("S")
"""The steps to the same kind of record, which a filter returns."""
V = TypeVar("V")
"""The tested record that a function receives."""
B = TypeVar("B", bound=Binding)
"""The names that such records can be bound to."""

_Turn: TypeAlias = Literal["next", "later"]
_USE_FILTER = ". A condition belongs into filter()"


class Steps(Generic[O, S, V, B]):
    """The records that a path reaches from its start.

    A record occurs once, however many ways lead to it. Every method returns
    new steps and leaves these unchanged, so several paths can continue from
    the same place.
    """

    _kind: ClassVar[str]

    def __init__(self, origin: O, path: Path) -> None:
        self._origin: O = origin
        self._path = path

    def _then(self, path: Path) -> S:
        several, _ = _CLASSES[self._kind]
        return cast(S, several(self._origin, path))

    def _named(self, binding: B) -> B:
        if binding._kind != self._kind:
            raise TypeError(f"expected a binding of kind {self._kind}, not {binding._kind}")
        return binding

    # ----- Base methods -----

    def filter(self, condition: Callable[[V], Condition]) -> S:
        """Keep the records for which the condition is true.

        The function receives the tested record. It can compare its properties
        and take further steps from it::

            events.filter(lambda e: (e.activity() == "pay") & (e.value("amount") > 100))
            objects.filter(lambda o: o.events().with_activity("pay").at_least(2))

        A comparison with a missing value is neither true nor false.
        """
        _, single = _CLASSES[self._kind]
        scope = Scope()
        tested = cast(V, single(scope, Path(self._kind)))
        return self._then(self._path.keep(scope, _expect_condition(condition(tested))))

    def bind(self, binding: str | B) -> S:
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

    def with_(self, path: Callable[[V], AnyPath]) -> S:
        """Keep the records from which the path leads to at least one record."""
        return self.filter(lambda v: expect(Steps, path(v), _USE_FILTER).exists())

    def without(self, path: Callable[[V], AnyPath]) -> S:
        """Keep the records from which the path leads nowhere."""
        return self.filter(lambda v: expect(Steps, path(v), _USE_FILTER).exactly(0))

    # Hidden from type checkers, which would accept every method otherwise.
    if not TYPE_CHECKING:

        def __getattr__(self, name: str) -> Never:
            raise AttributeError(_why_not(type(self), name), name=name, obj=self)


AnyPath: TypeAlias = Steps[Scope, Any, Any, Any]


def _expect_condition(found: object) -> Condition:
    hint = ". End the path with exists() or a count" if isinstance(found, Steps) else ""
    return expect(Condition, found, hint)


class Single(Record):
    """A single record that a condition can read: the tested one, or the one that
    a path from there leads to. If there is none, every comparison is unknown."""

    _origin: Scope
    _path: Path

    def _owner(self) -> Owner:
        return Owner.tested(self._origin, self._path)


I = TypeVar("I", bound=Identified)
N = TypeVar("N", EventBinding, ObjectBinding)


class IdentifiedSteps(Steps[O, S, I, N]):
    def with_id(self, id: str) -> S:
        """Keep the record with this external ID. An unknown ID matches nothing."""
        return self.filter(lambda v: v.id() == id)

    def with_ids(self, ids: Iterable[str]) -> S:
        """Keep the records with any of these external IDs."""
        return self.filter(lambda v: v.id().is_in(ids))

    def matching(self, binding: N) -> S:
        """Keep only the record that ``bind`` kept under this name."""
        return self.filter(lambda v: v.id() == self._named(binding).id())

    def excluding(self, binding: N) -> S:
        """Exclude the record that ``bind`` kept under this name."""
        return self.filter(lambda v: v.id() != self._named(binding).id())


Q = TypeVar("Q", bound=Qualified)


class QualifiedSteps(Steps[O, S, Q, B]):
    def with_qualifier(self, qualifier: str) -> S:
        """Keep those with this qualifier."""
        return self.filter(lambda v: v.qualifier() == qualifier)

    def with_qualifiers(self, qualifiers: Iterable[str]) -> S:
        """Keep those with any of these qualifiers. A missing one never matches."""
        return self.filter(lambda v: v.qualifier().is_in(qualifiers))

    def without_qualifier(self) -> S:
        """Keep those without a qualifier."""
        return self.filter(lambda v: v.qualifier().is_null())


class EventSteps(IdentifiedSteps[O, "EventSteps[O]", "SingleEvent", EventBinding]):
    """Steps that lead to events."""

    _kind = "event"

    def links(self) -> LinkSteps[O]:
        """Go to the links of these events."""
        return LinkSteps(self._origin, self._path.preimage("event"))

    # ----- Short forms -----

    def with_activity(self, activity: str) -> EventSteps[O]:
        """Keep the events of this activity, which the log must declare."""
        return self.filter(lambda e: e.activity() == activity)

    def with_activities(self, activities: Iterable[str]) -> EventSteps[O]:
        """Keep the events of any of these activities."""
        return self.filter(lambda e: e.activity().is_in(activities))

    def before(self, time: Time) -> EventSteps[O]:
        """Keep the events before this time, which is excluded."""
        return self.filter(lambda e: e.time() < time)

    def after(self, time: Time) -> EventSteps[O]:
        """Keep the events after this time, which is excluded."""
        return self.filter(lambda e: e.time() > time)

    def during(self, start: Time, end: Time) -> EventSteps[O]:
        """Keep the events from ``start`` on and before ``end``."""
        return self.filter(lambda e: (e.time() >= start) & (e.time() < end))

    def objects(self) -> ObjectSteps[O]:
        """Go to the objects linked to these events."""
        return self.links().objects()

    def objects_via(self, qualifier: str) -> ObjectSteps[O]:
        """Go to the objects linked to these events with this qualifier."""
        return self.links().with_qualifier(qualifier).objects()


class SingleEvent(Single, EventSteps[Scope], EventRecord):
    """An event that a condition can read, with its properties."""


class FromObjects(IdentifiedSteps[O, "ObjectSteps[O]", "SingleObject", ObjectBinding]):
    """What leads on from several objects as well as from a single one."""

    _kind = "object"

    def links(self) -> LinkSteps[O]:
        """Go to the links of these objects."""
        return LinkSteps(self._origin, self._path.preimage("object"))

    def relations(self, direction: Direction) -> RelationSteps[O]:
        """Go to the relations that start at these objects or lead to them."""
        end = "source" if direction == Direction.Outgoing else "target"
        return RelationSteps(self._origin, self._path.preimage(end))

    def reachable(
        self, max_depth: int | None, step: Callable[[SingleObject], ObjectSteps[Scope]]
    ) -> ObjectSteps[O]:
        """Go to the objects that 1 to ``max_depth`` repetitions of a path reach.

        ``None`` repeats it until nothing new is found::

            shipments.reachable(None, lambda o: o.targets_via("contains"))

        The filters of the path apply to every repetition. A start is only part
        of the result if a cycle leads back to it, or if another start reaches it.
        """
        start = Scope()
        reached = expect(ObjectSteps, step(SingleObject(start, Path("object"))))
        return self._then(self._path.repeat(start, reached._origin, reached._path, max_depth))

    # ----- Short forms -----

    def with_otype(self, otype: str) -> ObjectSteps[O]:
        """Keep the objects of this type, which the log must declare."""
        return self.filter(lambda o: o.otype() == otype)

    def with_otypes(self, otypes: Iterable[str]) -> ObjectSteps[O]:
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


class ObjectSteps(FromObjects[O]):
    """Steps that lead to objects."""

    def traces(self) -> Traces[O, EventSteps[O]]:
        """Turn to the traces of these objects, one for each of them.

        The trace of an object is the sequence of its events in the order of
        the log. Each event occurs once, however many links it has to the object.
        """
        return Traces(self._origin, self._path, Trace(), EventSteps)


class SingleObject(Single, FromObjects[Scope], ObjectRecord):
    """An object that a condition can read, with its properties."""

    def trace(self) -> Traces[Scope, SingleEvent]:
        """The trace of the object, see :meth:`ObjectSteps.traces`.

        Its first, last and nth event have properties. If there is no such event,
        a comparison of them is neither true nor false::

            orders.filter(lambda o: o.trace().last().activity() == "pay")
        """
        return Traces(self._origin, self._path, Trace(), SingleEvent)

    # ----- Short forms -----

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
        sources = self.links().filter(lambda link: link.event().activity() == source)
        return sources._turn(turn).events().with_activity(target).exists()


class LinkSteps(QualifiedSteps[O, "LinkSteps[O]", "SingleLink", LinkBinding]):
    """Steps that lead to links between events and objects."""

    _kind = "link"

    def events(self) -> EventSteps[O]:
        """Go to the events of these links."""
        return EventSteps(self._origin, self._path.image("event"))

    def objects(self) -> ObjectSteps[O]:
        """Go to the objects of these links."""
        return ObjectSteps(self._origin, self._path.image("object"))

    def _turn(self, turn: _Turn) -> LinkSteps[O]:
        """Go to the links of the same objects at the next event, or at all later ones."""
        return self._then(self._path.turn(turn))


class SingleLink(
    Single, QualifiedSteps[Scope, LinkSteps[Scope], "SingleLink", LinkBinding], Qualified
):
    """A link that a condition can read, with its properties."""

    _kind = "link"

    def event(self) -> SingleEvent:
        """The event of the link."""
        return SingleEvent(self._origin, self._path.image("event"))

    def object(self) -> SingleObject:
        """The object of the link."""
        return SingleObject(self._origin, self._path.image("object"))


class RelationSteps(QualifiedSteps[O, "RelationSteps[O]", "SingleRelation", RelationBinding]):
    """Steps that lead to directed relations between objects."""

    _kind = "relation"

    def sources(self) -> ObjectSteps[O]:
        """Go to the sources of these relations."""
        return ObjectSteps(self._origin, self._path.image("source"))

    def targets(self) -> ObjectSteps[O]:
        """Go to the targets of these relations."""
        return ObjectSteps(self._origin, self._path.image("target"))


class SingleRelation(
    Single, QualifiedSteps[Scope, RelationSteps[Scope], "SingleRelation", RelationBinding], Qualified
):
    """A relation that a condition can read, with its properties."""

    _kind = "relation"

    def source(self) -> SingleObject:
        """The source of the relation."""
        return SingleObject(self._origin, self._path.image("source"))

    def target(self) -> SingleObject:
        """The target of the relation."""
        return SingleObject(self._origin, self._path.image("target"))


E = TypeVar("E", bound=EventSteps[Any])
"""Where the first event of a trace leads: to several, or to the one of a single trace."""


class Traces(Generic[O, E]):
    """The traces of objects, one for each object."""

    def __init__(self, origin: O, objects: Path, events: Trace, steps: type[E]) -> None:
        self._origin: O = origin
        self._objects = objects
        self._events = events
        self._steps = steps

    def filter(self, condition: Callable[[SingleEvent], Condition]) -> Self:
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
        found = _expect_condition(condition(SingleEvent(scope, Path("event"))))
        return type(self)(self._origin, self._objects, self._events.keep(scope, found), self._steps)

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

    def first(self) -> E:
        """Go to the first event of each trace."""
        return self.nth(0)

    def last(self) -> E:
        """Go to the last event of each trace."""
        return self._steps(self._origin, self._objects.last(self._events))

    def nth(self, n: int) -> E:
        """Go to the event at this place of each trace. The first one is at 0.

        A trace that is too short leads to no event.
        """
        if n < 0:
            raise ValueError("a place in a trace is not negative. Use last() for the last event")
        return self._steps(self._origin, self._objects.nth(n, self._events))

    def pairs(self) -> PairSteps[O]:
        """Go to all pairs of events that follow each other directly in the trace.

        The same two events are a pair for each object that goes from one to
        the other::

            orders.traces().pairs().filter(
                lambda p: p.target().time() > p.source().time() + timedelta(days=2)
            )
        """
        return PairSteps(self._origin, self._objects.pairs(self._events))


class PairSteps(Steps[O, "PairSteps[O]", "SinglePair", Never]):
    """Steps that lead to pairs of events that follow each other directly."""

    _kind = "pair"

    def objects(self) -> ObjectSteps[O]:
        """Go to the object of each pair, whose trace contains it."""
        return ObjectSteps(self._origin, self._path.at("object"))

    def sources(self) -> EventSteps[O]:
        """Go to the first event of each pair."""
        return EventSteps(self._origin, self._path.at("source"))

    def targets(self) -> EventSteps[O]:
        """Go to the second event of each pair."""
        return EventSteps(self._origin, self._path.at("target"))


class SinglePair(Single, Steps[Scope, PairSteps[Scope], "SinglePair", Never]):
    """A pair that a condition can read, by its events and its object."""

    _kind = "pair"

    def object(self) -> SingleObject:
        """The object whose trace contains the pair."""
        return SingleObject(self._origin, self._path.at("object"))

    def source(self) -> SingleEvent:
        """The first event of the pair."""
        return SingleEvent(self._origin, self._path.at("source"))

    def target(self) -> SingleEvent:
        """The second event of the pair."""
        return SingleEvent(self._origin, self._path.at("target"))


# For each kind, the class of several records and that of a single one.
_CLASSES: dict[str, tuple[type[Any], type[Any]]] = {
    "event": (EventSteps, SingleEvent),
    "object": (ObjectSteps, SingleObject),
    "link": (LinkSteps, SingleLink),
    "relation": (RelationSteps, SingleRelation),
    "pair": (PairSteps, SinglePair),
}


def _why_not(steps: type[Steps[Any, Any, Any, Any]], name: str) -> str:
    """Why these steps do not have a method, and what to use instead."""
    if not name.startswith("_"):
        kind = steps._kind
        several, single = _CLASSES[kind]
        if issubclass(steps, Single) and hasattr(several, name):
            one = name.removesuffix("s")
            return f"this is a single {kind}. Use {one}() for its {one}"
        if hasattr(single, name):
            reason = f"only a single {kind} has {name}(), and these are several"
            if hasattr(several, f"{name}s"):
                return f"{reason}. Use {name}s()"
            return f"{reason}. Use `.filter(lambda {kind[0]}: ...)`, which tests each of them"
    return f"{steps.__name__!r} object has no attribute {name!r}"
