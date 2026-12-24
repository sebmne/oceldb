//! Attribute declarations and field lookup.
//!
//! [`Fields`] iterates over one owner's declarations. [`FieldKey`] accepts
//! a name or a resolved [`Field`] and [`FieldError`] describes failed lookups.

use crate::algebra::{A, FE, FO, Fibre, Key, Owner, T};
use crate::{DataType, OCEL};

/// A typed attribute declaration on one activity or object type.
///
/// A name identifies a field only within its owner. Fields on different
/// owners remain distinct even if their names and [`DataType`] match.
///
/// Resolve a field with [`Activity::field`](crate::Activity::field) or
/// [`OType::field`](crate::OType::field). Reuse it as a [`FieldKey`] for
/// records with the same owner in this log or its clones.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL};
///
/// let ocel = OCEL::builder()
///     .object_field("order", "status", DataType::String)
///     .object_field("order", "total", DataType::Float)
///     .build()?;
///
/// let order = ocel.otype("order").unwrap();
/// let fields: Vec<_> = order.fields().map(|f| (f.name(), f.data_type())).collect();
/// assert_eq!(fields, [("status", DataType::String), ("total", DataType::Float)]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Field<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) key: AnyField,
}

/// An element of F_E or of F_O.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AnyField {
    Event(Key<FE>),
    Object(Key<FO>),
}

impl<'a> Field<'a> {
    /// Returns the field's name.
    #[inline]
    pub fn name(self) -> &'a str {
        let log = &self.ocel.log;
        match self.key {
            AnyField::Event(f) => log.event_fields.name(f),
            AnyField::Object(f) => log.object_fields.name(f),
        }
    }

    /// Returns the type every value of this field has.
    #[inline]
    pub fn data_type(self) -> DataType {
        let log = &self.ocel.log;
        match self.key {
            AnyField::Event(f) => log.event_fields.data_type.of(f),
            AnyField::Object(f) => log.object_fields.data_type.of(f),
        }
    }
}

/// An iterator over the fields of one activity or object type, in
/// declaration order.
///
/// Returned by [`Activity::fields`](crate::Activity::fields) and
/// [`OType::fields`](crate::OType::fields).
pub struct Fields<'a> {
    ocel: &'a OCEL,
    keys: FieldKeys<'a>,
}

/// Keeps the two field ranges typed until an iterator yields a public handle.
enum FieldKeys<'a> {
    Event(Fibre<'a, FE>),
    Object(Fibre<'a, FO>),
}

impl<'a> Fields<'a> {
    /// Borrows the activity's contiguous range of event fields.
    #[inline]
    pub(crate) fn of_activity(ocel: &'a OCEL, a: Key<A>) -> Self {
        let keys = FieldKeys::Event(ocel.log.event_fields.owner.fibre(a));
        Self { ocel, keys }
    }

    /// Borrows the object type's contiguous range of object fields.
    #[inline]
    pub(crate) fn of_otype(ocel: &'a OCEL, t: Key<T>) -> Self {
        let keys = FieldKeys::Object(ocel.log.object_fields.owner.fibre(t));
        Self { ocel, keys }
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = Field<'a>;

    #[inline]
    fn next(&mut self) -> Option<Field<'a>> {
        let key = match &mut self.keys {
            FieldKeys::Event(keys) => AnyField::Event(keys.next()?),
            FieldKeys::Object(keys) => AnyField::Object(keys.next()?),
        };
        Some(Field {
            ocel: self.ocel,
            key,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.keys {
            FieldKeys::Event(keys) => keys.size_hint(),
            FieldKeys::Object(keys) => keys.size_hint(),
        }
    }
}

impl ExactSizeIterator for Fields<'_> {}

/// A field name or declaration accepted by attribute accessors.
///
/// Pass `&str` or `&String` for a lookup on the record's activity or object
/// type. For repeated reads, resolve the name once and pass the [`Field`].
/// Each read then only checks the log and owner.
///
/// This trait is sealed and cannot be implemented outside this crate.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp, Value};
///
/// let ocel = OCEL::builder()
///     .event_field("pay", "amount", DataType::Integer)
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .event_value("e1", "amount", Value::Integer(5))
///     .build()?;
/// let e1 = ocel.event("e1").unwrap();
///
/// let by_name = e1.value("amount")?;
/// let amount = e1.activity().field("amount").unwrap();
/// assert_eq!(e1.value(amount)?, by_name);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub trait FieldKey: sealed::Sealed {}

impl FieldKey for &str {}
impl FieldKey for &String {}
impl FieldKey for Field<'_> {}

pub(crate) mod sealed {
    use super::Field;

    /// Restricts field resolution to names and handles supplied by the crate.
    pub trait Sealed {
        /// The name, or the field itself.
        #[doc(hidden)]
        fn name_or_field(&self) -> Result<&str, Field<'_>>;
    }

    impl Sealed for &str {
        #[inline(always)]
        fn name_or_field(&self) -> Result<&str, Field<'_>> {
            Ok(self)
        }
    }

    impl Sealed for &String {
        #[inline(always)]
        fn name_or_field(&self) -> Result<&str, Field<'_>> {
            Ok(self.as_str())
        }
    }

    impl Sealed for Field<'_> {
        #[inline(always)]
        fn name_or_field(&self) -> Result<&str, Field<'_>> {
            Err(*self)
        }
    }
}

/// A sort that owns fields, with its side of [`AnyField`].
pub(crate) trait FieldOwner: Owner {
    /// Extracts the key for this kind of owner before checking the particular owner.
    fn pick(field: AnyField) -> Option<Key<Self::Field>>;
}

impl FieldOwner for A {
    #[inline]
    fn pick(field: AnyField) -> Option<Key<FE>> {
        match field {
            AnyField::Event(f) => Some(f),
            AnyField::Object(_) => None,
        }
    }
}

impl FieldOwner for T {
    #[inline]
    fn pick(field: AnyField) -> Option<Key<FO>> {
        match field {
            AnyField::Object(f) => Some(f),
            AnyField::Event(_) => None,
        }
    }
}

/// Resolves a name locally or validates a handle against its log and owner.
///
/// Check identity before indexing. A numerically valid key in one store
/// can point to an unrelated declaration in another store.
#[inline(always)]
pub(crate) fn resolve<X: FieldOwner>(
    key: impl FieldKey,
    ocel: &OCEL,
    owner: Key<X>,
) -> Result<Key<X::Field>, FieldError> {
    let fields = X::fields(&ocel.log);
    match key.name_or_field() {
        Ok(name) => fields
            .named(owner, name)
            .ok_or_else(|| FieldError::Undeclared(name.to_owned())),
        Err(field) => {
            // Keys tell sorts apart, not logs.
            if !std::sync::Arc::ptr_eq(&field.ocel.log, &ocel.log) {
                return Err(FieldError::OtherLog);
            }
            X::pick(field.key)
                .filter(|&f| fields.owner.of(f) == owner)
                .ok_or_else(|| FieldError::WrongOwner(field.name().to_owned()))
        }
    }
}

/// A field name or declaration that cannot be used on a record.
///
/// A missing assignment to a declared field is a successful read.
/// [`Event::value`](crate::Event::value) and
/// [`Object::value_at`](crate::Object::value_at) return `Ok(None)` in that case.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, FieldError, OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object_field("order", "status", DataType::String)
///     .object_field("item", "status", DataType::String)
///     .object("i1", "item")
///     .build()?;
/// let item = ocel.object("i1").expect("item added above");
/// let status = ocel.otype("order").and_then(|ty| ty.field("status")).expect("order field");
/// let t = Timestamp::from_unix_micros(0);
/// assert_eq!(item.value_at("status", t)?, None);
/// assert!(matches!(item.value_at(status, t), Err(FieldError::WrongOwner(_))));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldError {
    /// No field of this name is declared on the record's activity or
    /// object type. Holds the name.
    Undeclared(String),
    /// The [`Field`] is declared on another activity or object type, or
    /// is an event field read on an object, or the reverse. Holds the
    /// field's name.
    WrongOwner(String),
    /// The [`Field`] comes from an independent log. Clones of one [`OCEL`]
    /// share their declarations. Reopening the same store creates new ones.
    OtherLog,
}

impl std::fmt::Display for FieldError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Undeclared(name) => write!(f, "no field {name:?} is declared here"),
            Self::WrongOwner(name) => write!(f, "field {name:?} belongs to another type"),
            Self::OtherLog => write!(f, "the field belongs to another log"),
        }
    }
}

impl std::error::Error for FieldError {}
