"""Find the records of a log by following its links and relations."""

from ._oceldb import OCEL, Path, RecordBatch
from .expr import EventSteps, ObjectSteps

__all__ = ["Query", "RecordBatch"]


class Query:
    """The starting point for queries on one log.

    Take steps from its events or objects, and end with ``collect()``::

        orders = Query(ocel).objects().with_otype("order")
        paid = orders.with_(lambda o: o.events().with_activity("pay"))
        polars.DataFrame(paid.collect())
    """

    def __init__(self, ocel: OCEL) -> None:
        self._ocel = ocel

    def events(self) -> EventSteps[OCEL]:
        """Start at all events."""
        return EventSteps(self._ocel, Path("event"))

    def objects(self) -> ObjectSteps[OCEL]:
        """Start at all objects."""
        return ObjectSteps(self._ocel, Path("object"))
