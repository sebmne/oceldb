"""What a condition can read of a record, tested or bound."""

from collections.abc import Callable
from datetime import datetime
from typing import TypeAlias, TypeVar

from .. import _oceldb
from .._oceldb import Condition, Owner, Scalar, Scope
from .field import Field, _selector

Time: TypeAlias = datetime | Scalar
Whose: TypeAlias = Owner | tuple[str, str]

T = TypeVar("T")


def expect(expected: type[T], found: object, hint: str = "") -> T:
    """Check what a function has returned, as nothing else does."""
    if isinstance(found, expected):
        return found
    name = type(found).__name__
    raise TypeError(f"the function must return {expected.__name__}, not {name}{hint}")


class Record:
    def _whose(self) -> Whose:
        raise NotImplementedError


class Identified(Record):
    def id(self) -> Scalar:
        """The external ID, unique among events or among objects."""
        return _oceldb.read(self._whose(), "id")


class Qualified(Record):
    def qualifier(self) -> Scalar:
        """The qualifier, which can be missing. That differs from an empty text."""
        return _oceldb.read(self._whose(), "qualifier")


class EventRecord(Identified):
    def activity(self) -> Scalar:
        """The name of the event's activity."""
        return _oceldb.read(self._whose(), "activity")

    def time(self) -> Scalar:
        """The time of the event. A ``timedelta`` can move it."""
        return _oceldb.read(self._whose(), "time")

    def value(self, field: Field) -> Scalar:
        """The value of the event for a field."""
        return _oceldb.field_value(self._whose(), _selector(field))


class ObjectRecord(Identified):
    def otype(self) -> Scalar:
        """The name of the object's type."""
        return _oceldb.read(self._whose(), "otype")

    def value_at(self, field: Field, time: Time) -> Scalar:
        """The value of the object at a time, which can be that of an event."""
        return _oceldb.value_at(self._whose(), _selector(field), time)

    def values(self, field: Field) -> "Values":
        """All values that the object ever had, whatever the time."""
        return Values(self._whose(), field)


class LinkRecord(Qualified):
    pass


class RelationRecord(Qualified):
    pass


class Values:
    """All values that a field of an object ever had."""

    def __init__(self, whose: Whose, field: Field) -> None:
        self._whose = whose
        self._field = _selector(field)

    def any(self, condition: Callable[[Scalar], Condition]) -> Condition:
        """Require that the condition is true for at least one value."""
        scope = Scope()
        test = expect(Condition, condition(_oceldb.read(scope, "value")))
        return _oceldb.any(self._whose, self._field, scope, test)

    def all(self, condition: Callable[[Scalar], Condition]) -> Condition:
        """Require that the condition is true for every value, if there are any.

        It is neither true nor false if the type does not declare the field.
        """
        return ~self.any(lambda value: ~expect(Condition, condition(value)))
