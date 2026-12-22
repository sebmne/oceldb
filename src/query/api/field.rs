//! Select attribute declarations by name and, optionally, by OCEL type.
//!
//! A bare name must have a single type across all declaring activities
//! (for events) or object types (for objects). Use a typed selector when
//! the same name has several types, for example
//! `e.value(field::float("amount")).gt(100.0)`. This selects declarations
//! of the requested type without converting their values.

use std::marker::PhantomData;

use crate::query::logical::expr::Field;
use crate::{DataType, Timestamp};

/// An attribute requested for Arrow output. Pass a name for catalogue
/// inference or a typed selector such as [`float("amount")`](float).
#[derive(Clone, Debug)]
pub struct OutputSelector {
    pub(super) name: String,
    pub(super) data_type: Option<DataType>,
}

impl<S: Into<String>> From<S> for OutputSelector {
    fn from(name: S) -> Self {
        Self {
            name: name.into(),
            data_type: None,
        }
    }
}

impl<T> From<Selector<T>> for OutputSelector {
    fn from(selector: Selector<T>) -> Self {
        Self {
            name: selector.field.name,
            data_type: Some(selector.field.data_type),
        }
    }
}

/// An owned field name for [`value`](super::Var::value) or
/// [`value_at`](super::Var::value_at). The comparison usually infers `T`.
#[derive(Clone, Debug)]
pub struct Selector<T> {
    pub(super) field: Field,
    kind: PhantomData<T>,
}

// Each OCEL type has one Rust type for both forms of lookup.
macro_rules! selector {
    ($name:ident, $ty:ty, $kind:ident) => {
        impl<S: Into<String>> From<S> for Selector<$ty> {
            fn from(name: S) -> Self {
                Self {
                    field: Field {
                        name: name.into(),
                        data_type: DataType::$kind,
                        explicit: false,
                    },
                    kind: PhantomData,
                }
            }
        }

        #[doc = concat!("Selects declarations of this name with type [`DataType::", stringify!($kind), "`].")]
        pub fn $name(name: impl Into<String>) -> Selector<$ty> {
            let mut selector = Selector::<$ty>::from(name);
            selector.field.explicit = true;
            selector
        }
    };
}

selector!(integer, i64, Integer);
selector!(float, f64, Float);
selector!(boolean, bool, Boolean);
selector!(string, String, String);
selector!(time, Timestamp, Time);
