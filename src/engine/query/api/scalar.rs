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

impl Scalar<'static, Timestamp> {
    // Only literals and named bindings can be built outside a filter.
    // A local variable's invariant lifetime prevents it from reaching here.
    pub(super) fn in_scope<'s>(self) -> Scalar<'s, Timestamp> {
        Scalar::new(self.expr)
    }
}

impl<'s, T> Scalar<'s, Option<T>> {
    /// Tests for a missing qualifier or an unset declared attribute.
    /// An owner outside the selected declarations yields unknown even
    /// under negation. An empty string is present.
    pub fn is_null(self) -> Condition<'s> {
        Condition::new(Predicate::test(Test::IsNull(self.expr)))
    }

    /// Tests for a present value, including an empty string.
    /// An owner outside the selected declarations still yields unknown.
    pub fn is_not_null(self) -> Condition<'s> {
        !self.is_null()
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

    /// Tests equality with any of the supplied values.
    ///
    /// Literal event and object IDs are resolved once per execution.
    /// Other lists use equality comparisons joined by `or`. An empty list
    /// is always false, even for a missing value. Field and binding
    /// references are still validated.
    pub fn is_in(
        self,
        values: impl IntoIterator<Item = impl Into<Scalar<'s, Option<T::Base>>>>,
    ) -> Condition<'s> {
        let mut values = values.into_iter().map(|value| value.into().expr);
        if let Expr::Property(role, Property::Id(sort)) = &self.expr {
            let mut ids = Vec::new();
            while let Some(value) = values.next() {
                let Expr::String(id) = value else {
                    // A binding or attribute can change with every match.
                    let prefix = ids.into_iter().map(Expr::String);
                    return self.any_equal(prefix.chain([value]).chain(values));
                };
                ids.push(id);
            }
            if ids.len() <= 1 {
                // Preserve the empty-list validation and single-ID lookup.
                return self.any_equal(ids.into_iter().map(Expr::String));
            }
            return Condition::new(Predicate::test(Test::IdIn(role.clone(), *sort, ids)));
        }
        self.any_equal(values)
    }

    fn any_equal(self, values: impl Iterator<Item = Expr>) -> Condition<'s> {
        let comparisons = values.map(|value| compare(self.expr.clone(), Comparison::Eq, value));
        comparisons.reduce(Condition::or).unwrap_or_else(|| {
            // FALSE AND ... short-circuits even for unknown values. Keep the
            // left operand in the plan so an empty list cannot hide errors.
            let operand = Scalar::<Option<T::Base>>::new(self.expr);
            Scalar::from(false).eq(true).and(operand.is_null())
        })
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
