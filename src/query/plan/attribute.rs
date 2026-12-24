//! Find the declarations that an attribute name refers to.

use crate::DataType;
use crate::algebra::{Key, Log, Owner};
use crate::query::QueryError;
use crate::query::path::Field;

/// The declaration of one attribute for each activity or object type.
pub(crate) struct Declarations<F> {
    fields: Vec<Option<Key<F>>>,
    data_type: DataType,
}

impl<F> Declarations<F> {
    pub(super) fn find<X: Owner<Field = F>>(field: &Field, log: &Log) -> Result<Self, QueryError> {
        let name = || field.name.clone();
        let declared = X::fields(log);
        let owners = declared.owner.codomain().iter();
        let data_type = |f| declared.data_type.of(f);
        let mut fields: Vec<_> = owners.map(|x| declared.named(x, &field.name)).collect();
        let mut types = fields.iter().flatten().map(|&f| data_type(f));
        let Some(first) = types.next() else {
            return Err(QueryError::UnknownField(name()));
        };
        if !field.typed && types.any(|other| other != first) {
            return Err(QueryError::AmbiguousField(name()));
        }
        let expected = field.data_type.unwrap_or(first);
        for found in &mut fields {
            *found = found.filter(|&f| data_type(f) == expected);
        }
        if fields.iter().all(Option::is_none) {
            return Err(QueryError::FieldTypeMismatch {
                name: name(),
                expected,
            });
        }
        Ok(Self {
            fields,
            data_type: expected,
        })
    }

    /// The one type of all these declarations.
    pub(crate) fn data_type(&self) -> DataType {
        self.data_type
    }

    /// The declaration of this activity or object type, if it has one.
    pub(crate) fn of<X: Owner<Field = F>>(&self, owner: Key<X>) -> Option<Key<F>> {
        self.fields[owner.index()]
    }
}
