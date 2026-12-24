"""Choose a field by name and data type.

A name alone is enough if all activities, or all object types, declare it with
the same type. Values are never converted.
"""

from typing import NamedTuple, TypeAlias


class Selector(NamedTuple):
    """A field name with one data type, or with whichever type is declared."""

    name: str
    data_type: str | None


Field: TypeAlias = str | Selector


def integer(name: str) -> Selector:
    """Select the declarations of type integer."""
    return Selector(name, "integer")


def float(name: str) -> Selector:
    """Select the declarations of type float."""
    return Selector(name, "float")


def boolean(name: str) -> Selector:
    """Select the declarations of type boolean."""
    return Selector(name, "boolean")


def string(name: str) -> Selector:
    """Select the declarations of type string."""
    return Selector(name, "string")


def time(name: str) -> Selector:
    """Select the declarations of type time."""
    return Selector(name, "time")


def _selector(field: Field) -> Selector:
    return Selector(field, None) if isinstance(field, str) else field
