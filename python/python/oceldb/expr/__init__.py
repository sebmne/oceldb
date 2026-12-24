"""Describe records by the way that leads to them.

A path is only written down in Python. A function that is passed to a step
runs once at that time, and never while the query runs.
"""

from .._oceldb import Condition, Scalar, Scope
from . import binding, field
from ._property import Values
from ._steps import EventSteps, LinkSteps, ObjectSteps, RelationSteps, Steps

__all__ = [
    "Condition",
    "EventSteps",
    "LinkSteps",
    "ObjectSteps",
    "RelationSteps",
    "Scalar",
    "Scope",
    "Steps",
    "Values",
    "binding",
    "field",
]
