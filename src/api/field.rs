//! Attribute declarations and field lookup.
//!
//! [`Fields`] iterates over one owner's declarations. [`FieldKey`] accepts
//! a name or a resolved [`Field`] and [`FieldError`] describes failed lookups.

use std::sync::Arc;

use crate::store::{
    ActivityRow, EventFieldRow, Fields as Declared, OTypeRow, ObjectFieldRow, Row, Rows,
};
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
    pub(crate) row: AnyField,
}

/// A field of an activity or of an object type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AnyField {
    Event(EventFieldRow),
    Object(ObjectFieldRow),
}

impl<'a> Field<'a> {
    /// Returns the field's name.
    #[inline]
    pub fn name(self) -> &'a str {
        let store = &self.ocel.store;
        match self.row {
            AnyField::Event(f) => store.event_fields.name(f),
            AnyField::Object(f) => store.object_fields.name(f),
        }
    }

    /// Returns the type every value of this field has.
    #[inline]
    pub fn data_type(self) -> DataType {
        let store = &self.ocel.store;
        match self.row {
            AnyField::Event(f) => store.event_fields.data_type.get(f),
            AnyField::Object(f) => store.object_fields.data_type.get(f),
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
    rows: FieldRows<'a>,
}

/// Keeps the two field ranges typed until an iterator yields a public handle.
enum FieldRows<'a> {
    Event(Rows<'a, EventFieldRow>),
    Object(Rows<'a, ObjectFieldRow>),
}

impl<'a> Fields<'a> {
    /// Borrows the activity's contiguous range of event fields.
    #[inline]
    pub(crate) fn of_activity(ocel: &'a OCEL, a: ActivityRow) -> Self {
        let rows = FieldRows::Event(ocel.store.event_fields.by_owner.get(a).into());
        Self { ocel, rows }
    }

    /// Borrows the object type's contiguous range of object fields.
    #[inline]
    pub(crate) fn of_otype(ocel: &'a OCEL, t: OTypeRow) -> Self {
        let rows = FieldRows::Object(ocel.store.object_fields.by_owner.get(t).into());
        Self { ocel, rows }
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = Field<'a>;

    #[inline]
    fn next(&mut self) -> Option<Field<'a>> {
        let row = match &mut self.rows {
            FieldRows::Event(rows) => AnyField::Event(rows.next()?),
            FieldRows::Object(rows) => AnyField::Object(rows.next()?),
        };
        Some(Field {
            ocel: self.ocel,
            row,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.rows {
            FieldRows::Event(rows) => rows.size_hint(),
            FieldRows::Object(rows) => rows.size_hint(),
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

impl TryFrom<AnyField> for EventFieldRow {
    type Error = ();

    #[inline(always)]
    fn try_from(field: AnyField) -> Result<Self, ()> {
        match field {
            AnyField::Event(row) => Ok(row),
            AnyField::Object(_) => Err(()),
        }
    }
}

impl TryFrom<AnyField> for ObjectFieldRow {
    type Error = ();

    #[inline(always)]
    fn try_from(field: AnyField) -> Result<Self, ()> {
        match field {
            AnyField::Object(row) => Ok(row),
            AnyField::Event(_) => Err(()),
        }
    }
}

/// Finds a field by name, or checks that a field belongs to this owner.
///
/// The log is checked first, because the same number means another field in
/// another log.
#[inline(always)]
pub(crate) fn resolve<K: Row, F: Row + TryFrom<AnyField>>(
    key: impl FieldKey,
    ocel: &OCEL,
    fields: &Declared<K, F>,
    owner: K,
) -> Result<F, FieldError> {
    match key.name_or_field() {
        Ok(name) => {
            (fields.find(owner, name)).ok_or_else(|| FieldError::Undeclared(name.to_owned()))
        }
        Err(field) if !Arc::ptr_eq(&field.ocel.store, &ocel.store) => Err(FieldError::OtherLog),
        Err(field) => match F::try_from(field.row) {
            Ok(row) if fields.owner.get(row) == owner => Ok(row),
            _ => Err(FieldError::WrongOwner(field.name().to_owned())),
        },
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
