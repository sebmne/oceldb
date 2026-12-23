//! Typed predicates for properties and attributes of OCEL records.

use std::cell::Cell;
use std::marker::PhantomData;
use std::ops::Not;

use super::binding::Binding;
use super::field::Selector;
use super::{EventVar, LinkVar, ObjectVar, RelationVar, Scalar};
use crate::Timestamp;
use crate::query::logical::Sort;
use crate::query::logical::expr::{Attribute, Expr, Predicate, Property, RoleRef, Term};

// An outer filter and all its relative paths share one lifetime. Invariance
// prevents independent filters from shortening theirs to a common one.
pub(super) type Scope<'s> = PhantomData<fn(&'s ()) -> &'s ()>;

/// A symbolic role scoped to one [`filter`](super::Traversal::filter) call.
///
/// The role type `S` determines which properties are available. Reading
/// a property builds a [`Scalar`] expression without accessing a record.
#[derive(Clone, Copy, Debug)]
pub struct Var<'s, S> {
    role: S,
    // Shared only during planning. Sibling branches need disjoint role IDs.
    pub(super) next: &'s Cell<usize>,
    scope: Scope<'s>,
}

impl<'s, S> Var<'s, S> {
    fn reference(self) -> RoleRef
    where
        S: Into<crate::query::logical::Role>,
    {
        RoleRef::Local(self.role.into())
    }

    pub(super) fn current(&self) -> &S {
        &self.role
    }

    pub(super) fn new(role: S, next: &'s Cell<usize>) -> Self {
        Self {
            role,
            next,
            scope: PhantomData,
        }
    }
}

// A Var belongs to exactly one filter. A Binding borrows only its name,
// so its scalar reads can participate in any filter's scope.
macro_rules! properties {
    ($kind:ident<$lifetime:lifetime>) => {
        impl<'s> $kind<$lifetime, EventVar> {
            /// The external event ID.
            pub fn id(self) -> Scalar<'s, String> {
                Scalar::property(self.reference(), Property::Id(Sort::Event))
            }

            /// The name of the event's activity.
            pub fn activity(self) -> Scalar<'s, String> {
                Scalar::property(self.reference(), Property::Activity)
            }

            /// The event timestamp.
            pub fn time(self) -> Scalar<'s, Timestamp> {
                Scalar::property(self.reference(), Property::Time)
            }

            /// Reads an event attribute. A bare name must have one type across
            /// all activities that declare it. Use a [typed selector](super::field)
            /// to restrict a mixed name, as in `e.value(field::float("amount"))`.
            ///
            /// A comparison such as `e.value("currency").eq("EUR")` infers the
            /// expected type. For a null test, supply it with
            /// `e.value::<String>("currency").is_null()`.
            pub fn value<T>(self, field: impl Into<Selector<T>>) -> Scalar<'s, Option<T>> {
                Scalar::new(Expr::Attribute(Box::new(Attribute::Event(
                    self.reference(),
                    field.into().field,
                ))))
            }
        }

        impl<'s> $kind<$lifetime, ObjectVar> {
            /// The external object ID.
            pub fn id(self) -> Scalar<'s, String> {
                Scalar::property(self.reference(), Property::Id(Sort::Object))
            }

            /// The name of the object's type.
            pub fn otype(self) -> Scalar<'s, String> {
                Scalar::property(self.reference(), Property::OType)
            }

            /// Reads the object's attribute as of a [`Timestamp`] or a visible
            /// event's time, as in `o.value_at("status", e.time()).eq("paid")`.
            ///
            /// The last assignment effective at or before that instant wins,
            /// including initial values. A bare name must have one type across
            /// all declaring object types. See [typed selectors](super::field).
            pub fn value_at<T>(
                self,
                field: impl Into<Selector<T>>,
                time: impl Into<Scalar<'s, Timestamp>>,
            ) -> Scalar<'s, Option<T>> {
                let at = time.into().time_source();
                Scalar::new(Expr::Attribute(Box::new(Attribute::Object(
                    self.reference(),
                    field.into().field,
                    at,
                ))))
            }
        }

        impl<'s> $kind<$lifetime, LinkVar> {
            /// The link qualifier, which may be absent.
            pub fn qualifier(self) -> Scalar<'s, Option<String>> {
                Scalar::property(self.reference(), Property::Qualifier)
            }
        }

        impl<'s> $kind<$lifetime, RelationVar> {
            /// The relation qualifier, which may be absent.
            pub fn qualifier(self) -> Scalar<'s, Option<String>> {
                Scalar::property(self.reference(), Property::Qualifier)
            }
        }
    };
}

properties!(Var<'s>);
properties!(Binding<'_>);

/// A logical condition tied to one filter.
///
/// Combine comparisons with [`and`](Self::and) and [`or`](Self::or).
/// Use `!` to negate a condition, as in `!link.qualifier().is_null()`.
/// Boolean operators can be chained in a loop. The engine processes
/// the resulting expression iteratively and short-circuits each match.
#[derive(Clone, Debug)]
#[must_use]
pub struct Condition<'s> {
    pub(super) predicate: Predicate,
    scope: Scope<'s>,
}

impl<'s> Condition<'s> {
    pub(super) fn new(predicate: Predicate) -> Self {
        Self {
            predicate,
            scope: PhantomData,
        }
    }

    /// Requires both conditions.
    pub fn and(self, other: Self) -> Self {
        Self::new(self.predicate.combine(Term::And, other.predicate))
    }

    /// Requires at least one of the conditions.
    pub fn or(self, other: Self) -> Self {
        Self::new(self.predicate.combine(Term::Or, other.predicate))
    }
}

impl Not for Condition<'_> {
    type Output = Self;

    fn not(self) -> Self {
        Self::new(self.predicate.negate())
    }
}
