//! [`OType`], the type of an object, and the iterator [`OTypes`].

use crate::store::{OTypeRow, Row, Rows};
use crate::{Field, Fields, OCEL, Objects};

/// A declaration shared by all objects of one object type.
///
/// The name is unique among object types in this log. A declaration can have
/// fields even when it has no objects. Use [`Self::field`] to resolve a
/// field before reading it across [`Self::objects`].
///
/// Obtain a handle from [`OCEL::otype`], [`OCEL::otypes`] or
/// [`Object::otype`](crate::Object::otype).
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL};
///
/// let ocel = OCEL::builder()
///     .object_field("order", "status", DataType::String)
///     .object("o1", "order")
///     .build()?;
///
/// let order = ocel.otype("order").unwrap();
/// assert_eq!(order.name(), "order");
/// assert_eq!(order.objects().len(), 1);
/// assert_eq!(order.field("status").unwrap().data_type(), DataType::String);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct OType<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) row: OTypeRow,
}

impl<'a> OType<'a> {
    /// Returns the zero-based position of this object type in [`OCEL::otypes`].
    ///
    /// The positions run from zero to the number of object types, so they can be
    /// places in a list with one entry for each. Use [`Self::name`] for
    /// references across logs, which can declare them in another order.
    #[inline]
    pub fn index(self) -> usize {
        self.row.index()
    }

    /// Returns the type's name.
    #[inline]
    pub fn name(self) -> &'a str {
        self.ocel.store.otypes.get(self.row)
    }

    /// Returns the objects of this type, in the order they were added to
    /// the builder.
    ///
    /// The iterator knows its length without reading the objects.
    #[inline]
    pub fn objects(self) -> Objects<'a> {
        Objects {
            ocel: self.ocel,
            rows: self.ocel.store.objects.by_otype.get(self.row).into(),
        }
    }

    /// Returns the fields declared on this type, in declaration order.
    ///
    /// Every object of the type has these fields, whether or not it has a
    /// value for them.
    #[inline]
    pub fn fields(self) -> Fields<'a> {
        Fields::of_otype(self.ocel, self.row)
    }

    /// Looks up a field by name within this object type.
    ///
    /// Returns `None` if the field is undeclared. Passing the returned [`Field`]
    /// to [`Object::value_at`](crate::Object::value_at) avoids repeating the
    /// name lookup. A declaration from another object type remains distinct
    /// even if its name and data type match.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, OCEL};
    ///
    /// let ocel = OCEL::builder()
    ///     .object_field("order", "status", DataType::String)
    ///     .build()?;
    /// let declaration = ocel.otype("order").expect("declared by the field");
    /// assert!(declaration.field("status").is_some());
    /// assert!(declaration.field("unknown").is_none());
    /// assert_eq!(declaration.objects().len(), 0);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn field(self, name: &str) -> Option<Field<'a>> {
        // A type has few fields: a scan beats a hash table here.
        self.fields().find(|f| f.name() == name)
    }
}

/// An iterator over object type declarations in order of first mention.
///
/// [`OCEL::otypes`] includes declarations with no objects.
///
/// The remaining declarations print as a table like [`Events`](crate::Events),
/// with the number of objects and the attributes as `(name, type)`. It shows up
/// to 50 rows.
#[derive(Clone)]
pub struct OTypes<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) rows: Rows<'a, OTypeRow>,
}

impl<'a> Iterator for OTypes<'a> {
    type Item = OType<'a>;

    #[inline]
    fn next(&mut self) -> Option<OType<'a>> {
        let row = self.rows.next()?;
        Some(OType {
            ocel: self.ocel,
            row,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for OTypes<'_> {}
