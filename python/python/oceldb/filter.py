"""Reduce a log by rules that keep or remove records."""

from collections.abc import Callable, Iterable
from os import PathLike
from typing import Any, TypeAlias

from . import _oceldb
from ._oceldb import OCEL, Path
from .expr._property import expect
from .expr._steps import Left, Steps

__all__ = ["Filter", "Left"]

Rule: TypeAlias = Callable[[Left], Steps[Left, Any, Any, Any]]


class Filter:
    """A list of rules that keep or remove records of one log.

    Each rule sees only what the rules before it have left. ``collect()``
    returns a new log without the events and objects that have no link or
    relation anymore::

        paid = (
            Filter(ocel)
            .remove(lambda log: log.events().with_activity("print label"))
            .keep(lambda log: log.objects().with_(lambda o: o.events().with_activity("pay")))
            .collect()
        )
    """

    def __init__(self, ocel: OCEL) -> None:
        self._ocel = ocel
        self._rules: list[tuple[bool, Path]] = []

    def _then(self, is_kept: bool, records: Rule) -> "Filter":
        hint = ". A rule selects records, as in `log.events().with_activity(...)`"
        steps = expect(Steps, records(Left()), hint)
        if not isinstance(steps._origin, Left):
            raise TypeError("a rule has to start at the log that its function receives")
        filter = Filter(self._ocel)
        filter._rules = [*self._rules, (is_kept, steps._path)]
        return filter

    def keep(self, records: Rule) -> "Filter":
        """Keep only these records among those of their kind."""
        return self._then(True, records)

    def remove(self, records: Rule) -> "Filter":
        """Remove these records."""
        return self._then(False, records)

    def collect(self) -> OCEL:
        """Apply the rules and return the remaining log.

        Raises ``PlanError`` if a name, a type or a step does not fit the log.
        """
        return _oceldb.reduce(self._ocel, self._rules, None)

    def write(self, dir: str | PathLike[str]) -> OCEL:
        """Apply the rules and store the remaining log at ``dir``, for ``OCEL.open``."""
        return _oceldb.reduce(self._ocel, self._rules, dir)

    # ----- Short forms -----

    def keep_activities(self, names: Iterable[str]) -> "Filter":
        """Keep only the events of these activities."""
        return self.keep(lambda log: log.events().with_activities(names))

    def remove_activities(self, names: Iterable[str]) -> "Filter":
        """Remove the events of these activities."""
        return self.remove(lambda log: log.events().with_activities(names))

    def keep_otypes(self, names: Iterable[str]) -> "Filter":
        """Keep only the objects of these types."""
        return self.keep(lambda log: log.objects().with_otypes(names))

    def remove_otypes(self, names: Iterable[str]) -> "Filter":
        """Remove the objects of these types."""
        return self.remove(lambda log: log.objects().with_otypes(names))
