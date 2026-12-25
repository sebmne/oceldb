//! What a filter tests: values, comparisons, counts and conditions.

use std::marker::PhantomData;
use std::ops::{Add, Not, Sub};
use std::time::Duration;

use super::Steps;
use super::language::{Connective, Field, Literal, Operand, Owner, Property, Scope, Test};
use crate::Timestamp;

/// What a [`filter`](super::Steps::filter) requires of a record.
///
/// Obtain one by comparing a [`Scalar`], by counting the records at the end
/// of a path, as with [`exists`](super::Steps::exists), or by testing
/// [`Values`]. Combine conditions with [`Self::and`], [`Self::or`] and `!`.
///
/// A comparison with a missing value is neither true nor false, and `!` does
/// not change that. A filter only keeps records whose condition is true.
///
/// # Examples
///
/// ```
/// use oceldb::{OCEL, Query, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "pay", Timestamp::from_unix_micros(10))
///     .link("e1", "o1", Some("invoice"))
///     .link("e1", "o1", None)
///     .build()?;
///
/// let links = Query::new(&ocel).events().links();
/// let other = links.filter(|l| !l.qualifier().eq("payer"));
/// assert_eq!(other.collect()?.num_rows(), 1);
/// let other = links.filter(|l| {
///     let missing = l.qualifier().is_null();
///     missing.or(!l.qualifier().eq("payer"))
/// });
/// assert_eq!(other.collect()?.num_rows(), 2);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
#[must_use]
pub struct Condition {
    #[doc(hidden)]
    pub test: Test,
}

impl Condition {
    #[doc(hidden)]
    pub fn new(test: Test) -> Self {
        Self { test }
    }

    /// Requires both conditions.
    ///
    /// If one is false, the result is false even if the other is unknown.
    pub fn and(self, other: Self) -> Self {
        self.combine(Connective::And, other)
    }

    /// Requires at least one of the conditions.
    ///
    /// If one is true, the result is true even if the other is unknown.
    pub fn or(self, other: Self) -> Self {
        self.combine(Connective::Or, other)
    }

    /// Keeps a chain such as `a.or(b).or(c)` flat, however long it is.
    fn combine(self, connective: Connective, other: Self) -> Self {
        let parts = |test| match test {
            Test::Combine(c, parts) if c == connective => parts,
            test => vec![test],
        };
        let mut all = parts(self.test);
        all.extend(parts(other.test));
        Self::new(Test::Combine(connective, all))
    }
}

impl Not for Condition {
    type Output = Self;

    fn not(self) -> Self {
        Self::new(match self.test {
            Test::Not(test) => *test,
            test => Test::Not(Box::new(test)),
        })
    }
}

/// A path inside a filter becomes a condition by counting the distinct
/// records at its end.
impl<S> Steps<Scope, S> {
    /// Requires that the path leads to at least one record.
    ///
    /// [`with`](Self::with) and [`without`](Self::without) are shorter if this is
    /// the whole condition.
    pub fn exists(&self) -> Condition {
        self.at_least(1)
    }

    /// Requires that the path leads to at least `n` distinct records.
    ///
    /// Several ways to one record count once. To count links or relations, end
    /// the path at them.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", Some("payer"))
    ///     .link("e1", "o1", Some("invoice"))
    ///     .build()?;
    ///
    /// let orders = Query::new(&ocel).objects();
    /// let by_links = orders.filter(|o| o.links().at_least(2));
    /// let by_events = orders.filter(|o| o.events().at_least(2));
    /// assert_eq!(by_links.collect()?.num_rows(), 1);
    /// assert_eq!(by_events.collect()?.num_rows(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn at_least(&self, n: usize) -> Condition {
        self.count(n, usize::MAX)
    }

    /// Requires that the path leads to at most `n` distinct records.
    ///
    /// This includes a path that leads nowhere. See [`Self::at_least`] for what
    /// counts.
    pub fn at_most(&self, n: usize) -> Condition {
        self.count(0, n)
    }

    /// Requires that the path leads to exactly `n` distinct records.
    ///
    /// See [`Self::at_least`] for what counts.
    pub fn exactly(&self, n: usize) -> Condition {
        self.count(n, n)
    }

    fn count(&self, min: usize, max: usize) -> Condition {
        let (scope, path) = (self.origin.clone(), self.path.clone());
        Condition::new(Test::Count(scope, path, min, max))
    }
}

/// A value of type `T` that a filter compares.
///
/// Obtain one from a property of the tested record, such as
/// [`time`](super::Steps::time), or of a record that
/// [`bind`](super::Steps::bind) kept. Numbers, texts, `bool` and
/// [`Timestamp`] convert into one, so a comparison accepts both.
///
/// `T` is `i64`, `f64`, `bool`, `String` or [`Timestamp`]. An `Option` marks
/// a value that can be missing.
#[derive(Clone, Debug)]
pub struct Scalar<T> {
    pub(crate) operand: Operand,
    kind: PhantomData<fn() -> T>,
}

impl<T> Scalar<T> {
    pub(crate) fn new(operand: Operand) -> Self {
        let kind = PhantomData;
        Self { operand, kind }
    }

    fn literal(value: Literal) -> Self {
        Self::new(Operand::Literal(value))
    }
}

impl<T> Scalar<Option<T>> {
    /// Requires that the value is missing. An empty text is not missing.
    ///
    /// This is neither true nor false for an attribute that the activity or
    /// object type of the record does not declare.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .event_field("pay", "note", DataType::String)
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "ship", t(20))
    ///     .build()?;
    ///
    /// // Nothing is compared here, so the type is given.
    /// let empty = Query::new(&ocel)
    ///     .events()
    ///     .filter(|e| e.value::<String>("note").is_null());
    /// assert_eq!(empty.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn is_null(&self) -> Condition {
        Condition::new(Test::IsNull(self.operand.clone()))
    }

    /// Requires that the value is not missing. Short for `!is_null()`.
    pub fn is_not_null(&self) -> Condition {
        !self.is_null()
    }
}

impl<T: Comparable> Scalar<T> {
    /// Requires that both values are equal.
    pub fn eq(&self, right: impl Into<Scalar<Option<T::Base>>>) -> Condition {
        let (left, right) = (self.operand.clone(), right.into().operand);
        Condition::new(match left {
            // Equality is symmetric. A property on the left can use its names.
            Operand::Literal(_) => Test::In(right, vec![left]),
            _ => Test::In(left, vec![right]),
        })
    }

    /// Requires that the value equals any of the others.
    ///
    /// Repeated values have no effect. With an empty list this is always false,
    /// even for a missing value.
    pub fn is_in(
        &self,
        values: impl IntoIterator<Item = impl Into<Scalar<Option<T::Base>>>>,
    ) -> Condition {
        let values = values.into_iter().map(|value| value.into().operand);
        Condition::new(Test::In(self.operand.clone(), values.collect()))
    }
}

impl<T: Comparable> Scalar<T>
where
    T::Base: Ordered,
{
    /// Requires that a number or time is less than the other one.
    pub fn lt(&self, right: impl Into<Scalar<Option<T::Base>>>) -> Condition {
        Condition::new(Test::Less(self.operand.clone(), right.into().operand))
    }

    /// Requires that a number or time is less than or equal to the other one.
    pub fn le(&self, right: impl Into<Scalar<Option<T::Base>>>) -> Condition {
        Condition::new(Test::LessOrEqual(
            self.operand.clone(),
            right.into().operand,
        ))
    }

    /// Requires that a number or time is greater than the other one.
    pub fn gt(&self, right: impl Into<Scalar<Option<T::Base>>>) -> Condition {
        Condition::new(Test::Less(right.into().operand, self.operand.clone()))
    }

    /// Requires that a number or time is greater than or equal to the other one.
    pub fn ge(&self, right: impl Into<Scalar<Option<T::Base>>>) -> Condition {
        Condition::new(Test::LessOrEqual(
            right.into().operand,
            self.operand.clone(),
        ))
    }
}

/// Moves a time forward, as in `payment.time() + Duration::from_secs(3600)`.
///
/// Times are precise to the microsecond, so anything finer is dropped.
impl<T: Comparable<Base = Timestamp>> Add<Duration> for Scalar<T> {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        self.shift(micros(duration))
    }
}

/// Moves a time backward, with the same precision.
impl<T: Comparable<Base = Timestamp>> Sub<Duration> for Scalar<T> {
    type Output = Self;

    fn sub(self, duration: Duration) -> Self {
        self.shift(-micros(duration))
    }
}

/// Durations beyond the range of times reach its end.
fn micros(duration: Duration) -> i64 {
    duration.as_micros().try_into().unwrap_or(i64::MAX)
}

impl<T: Comparable<Base = Timestamp>> Scalar<T> {
    /// Several shifts become one.
    fn shift(self, by: i64) -> Self {
        Self::new(match self.operand {
            Operand::Shifted(time, first) => Operand::Shifted(time, first.saturating_add(by)),
            time => Operand::Shifted(Box::new(time), by),
        })
    }
}

/// All values that an attribute of an object ever had, whatever the time.
///
/// Obtain them from [`values`](super::Steps::values).
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};
///
/// let ocel = OCEL::builder()
///     .object_field("item", "price", DataType::Float)
///     .object("i1", "item")
///     .object("i2", "item")
///     .object_value("i1", "price", EffectiveTime::Initial, Value::Float(5.0))
///     .object_value("i1", "price", Timestamp::from_unix_micros(20), Value::Float(9.0))
///     .build()?;
///
/// let items = Query::new(&ocel).objects();
/// let raised = items.filter(|i| i.values("price").any(|p| p.gt(8.0)));
/// assert_eq!(raised.collect()?.num_rows(), 1);
/// // i2 has no price at all.
/// let cheap = items.filter(|i| i.values("price").all(|p| p.lt(10.0)));
/// assert_eq!(cheap.collect()?.num_rows(), 2);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct Values<T> {
    owner: Owner,
    field: Field,
    kind: PhantomData<fn() -> T>,
}

impl<T> Values<T> {
    pub(crate) fn new(owner: Owner, field: Field) -> Self {
        let kind = PhantomData;
        Self { owner, field, kind }
    }

    /// Requires that the condition is true for at least one value.
    ///
    /// The closure always speaks about a single value, so
    /// `|v| v.gt(1.0).and(v.lt(5.0))` needs one value between the two.
    pub fn any(&self, condition: impl FnOnce(&Scalar<Option<T>>) -> Condition) -> Condition {
        let scope = Scope::new();
        let value = Operand::Property(Owner::Tested(scope.clone()), Property::Value);
        let test = Box::new(condition(&Scalar::new(value)).test);
        let (owner, field) = (self.owner.clone(), self.field.clone());
        Condition::new(Test::Any(owner, field, scope, test))
    }

    /// Requires that the condition is true for every value.
    ///
    /// It is also true for an object without any value. Add [`Self::any`] to
    /// exclude those. For an object whose type does not declare the attribute,
    /// it is neither true nor false.
    pub fn all(&self, condition: impl FnOnce(&Scalar<Option<T>>) -> Condition) -> Condition {
        !self.any(|value| !condition(value))
    }
}

/// The type of a value without its `Option`. It lets a value that is always
/// present be compared with one that can be missing.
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

/// The types with an order: numbers and times.
pub trait Ordered {}
impl Ordered for Timestamp {}
impl Ordered for i64 {}
impl Ordered for f64 {}

// Literals. One implementation for each type lets the compiler infer the
// type of an attribute from the value it is compared with.
macro_rules! literals {
    ($($type:ty => $literal:ident),+) => {$(
        impl From<$type> for Scalar<Option<$type>> {
            fn from(value: $type) -> Self {
                Self::literal(Literal::$literal(value))
            }
        }
    )+};
}

literals!(Timestamp => Time, i64 => Integer, f64 => Float, bool => Boolean);

impl From<Timestamp> for Scalar<Timestamp> {
    fn from(value: Timestamp) -> Self {
        Self::literal(Literal::Time(value))
    }
}

impl<T: Into<String>> From<T> for Scalar<String> {
    fn from(value: T) -> Self {
        Self::literal(Literal::String(value.into()))
    }
}

impl<T: Into<String>> From<T> for Scalar<Option<String>> {
    fn from(value: T) -> Self {
        Self::literal(Literal::String(value.into()))
    }
}

impl From<Scalar<Timestamp>> for Scalar<Option<Timestamp>> {
    fn from(value: Scalar<Timestamp>) -> Self {
        Self::new(value.operand)
    }
}

impl From<Scalar<String>> for Scalar<Option<String>> {
    fn from(value: Scalar<String>) -> Self {
        Self::new(value.operand)
    }
}
