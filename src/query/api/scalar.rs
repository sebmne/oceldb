//! Typed comparisons and literal conversions for query predicates.

use std::marker::PhantomData;

use super::Condition;
use super::filter::Scope;
use crate::Timestamp;
use crate::query::logical::expr::{
    Comparison, Expr, Predicate, Property, RoleRef, Test, TimeSource,
};

/// A typed scalar expression in a filter.
///
/// Compare expressions of the same type within one filter. Attribute
/// values can be `i64`, `f64`, `bool`, `String` or [`Timestamp`]. The plan
/// owns the field names and text literals.
#[derive(Clone, Debug)]
pub struct Scalar<'s, T> {
    expr: Expr,
    scope: Scope<'s>,
    kind: PhantomData<T>,
}

impl<'s, T> Scalar<'s, T> {
    pub(super) fn new(expr: Expr) -> Self {
        Self {
            expr,
            scope: PhantomData,
            kind: PhantomData,
        }
    }

    pub(super) fn property(role: RoleRef, property: Property) -> Self {
        Self::new(Expr::Property(role, property))
    }
}

impl Scalar<'_, Timestamp> {
    pub(super) fn time_source(self) -> TimeSource<RoleRef> {
        match self.expr {
            Expr::Time(t) => TimeSource::Literal(t),
            Expr::Property(event, Property::Time) => TimeSource::Event(event),
            _ => unreachable!("only literals and event times are non-null timestamps"),
        }
    }
}

impl<'s, T> Scalar<'s, Option<T>> {
    /// Tests for a missing qualifier or an unset declared attribute.
    /// An owner outside the selected declarations yields unknown even
    /// under negation. An empty string is present.
    pub fn is_null(self) -> Condition<'s> {
        Condition::new(Predicate::test(Test::IsNull(self.expr)))
    }
}

// Compare nullable attributes with required properties in either order.
// Only comparisons widen a required operand to its nullable counterpart.
pub trait Comparable {
    type Base;
}

impl<T> Comparable for Option<T> {
    type Base = T;
}

impl Comparable for Timestamp {
    type Base = Self;
}

impl Comparable for String {
    type Base = Self;
}

pub trait Ordered {}
impl Ordered for Timestamp {}
impl Ordered for i64 {}
impl Ordered for f64 {}

impl<'s, T: Comparable> Scalar<'s, T> {
    /// Tests for equality. A comparison involving a missing value
    /// yields unknown, including under negation.
    pub fn eq(self, right: impl Into<Scalar<'s, Option<T::Base>>>) -> Condition<'s> {
        compare(self.expr, Comparison::Eq, right.into().expr)
    }
}

impl<'s, T: Comparable> Scalar<'s, T>
where
    T::Base: Ordered,
{
    /// Strictly less than the given number or timestamp.
    pub fn lt(self, right: impl Into<Scalar<'s, Option<T::Base>>>) -> Condition<'s> {
        compare(self.expr, Comparison::Lt, right.into().expr)
    }

    /// Less than or equal to the given number or timestamp.
    pub fn le(self, right: impl Into<Scalar<'s, Option<T::Base>>>) -> Condition<'s> {
        compare(self.expr, Comparison::Le, right.into().expr)
    }

    /// Strictly greater than the given number or timestamp.
    pub fn gt(self, right: impl Into<Scalar<'s, Option<T::Base>>>) -> Condition<'s> {
        compare(right.into().expr, Comparison::Lt, self.expr)
    }

    /// Greater than or equal to the given number or timestamp.
    pub fn ge(self, right: impl Into<Scalar<'s, Option<T::Base>>>) -> Condition<'s> {
        compare(right.into().expr, Comparison::Le, self.expr)
    }
}

fn compare<'s>(left: Expr, op: Comparison, right: Expr) -> Condition<'s> {
    Condition::new(Predicate::test(Test::Compare(left, op, right)))
}

impl From<Timestamp> for Scalar<'_, Timestamp> {
    fn from(value: Timestamp) -> Self {
        Self::new(Expr::Time(value))
    }
}

impl<T: Into<String>> From<T> for Scalar<'_, String> {
    fn from(value: T) -> Self {
        Self::new(Expr::String(value.into()))
    }
}

impl<T: Into<String>> From<T> for Scalar<'_, Option<String>> {
    fn from(value: T) -> Self {
        Self::new(Expr::String(value.into()))
    }
}

impl<'s> From<Scalar<'s, Timestamp>> for Scalar<'s, Option<Timestamp>> {
    fn from(value: Scalar<'s, Timestamp>) -> Self {
        Self::new(value.expr)
    }
}

impl<'s> From<Scalar<'s, String>> for Scalar<'s, Option<String>> {
    fn from(value: Scalar<'s, String>) -> Self {
        Self::new(value.expr)
    }
}

impl From<Timestamp> for Scalar<'_, Option<Timestamp>> {
    fn from(value: Timestamp) -> Self {
        Self::new(Expr::Time(value))
    }
}

impl From<i64> for Scalar<'_, Option<i64>> {
    fn from(value: i64) -> Self {
        Self::new(Expr::Integer(value))
    }
}

impl From<f64> for Scalar<'_, Option<f64>> {
    fn from(value: f64) -> Self {
        Self::new(Expr::Float(value))
    }
}

impl From<bool> for Scalar<'_, Option<bool>> {
    fn from(value: bool) -> Self {
        Self::new(Expr::Boolean(value))
    }
}
