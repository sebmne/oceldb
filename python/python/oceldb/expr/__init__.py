"""Describe records by the way that leads to them.

A path is only written down in Python. A function that is passed to a step
runs once at that time, and never while the query runs.
"""

from .._oceldb import Condition, Scalar, Scope
from . import binding, field
from ._property import Values
from ._steps import (
    EventSteps,
    LinkSteps,
    ObjectSteps,
    PairSteps,
    RelationSteps,
    SingleEvent,
    SingleLink,
    SingleObject,
    SinglePair,
    SingleRelation,
    Steps,
    Traces,
)

__all__ = [
    "Condition",
    "EventSteps",
    "LinkSteps",
    "ObjectSteps",
    "PairSteps",
    "RelationSteps",
    "Scalar",
    "Scope",
    "SingleEvent",
    "SingleLink",
    "SingleObject",
    "SinglePair",
    "SingleRelation",
    "Steps",
    "Traces",
    "Values",
    "binding",
    "field",
]
