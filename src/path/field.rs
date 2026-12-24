//! Selectors that choose an attribute by name and type.
//!
//! Activities can declare the same name with different types, and so can
//! object types. The name alone is enough if all of them agree. Otherwise
//! choose one type, for example with [`float`]. Values are never converted.
//! A record that declares the name with another type counts as if it did not
//! declare it.
//!
//! | Selector | Rust type | Compared with |
//! |---|---|---|
//! | [`integer`] | `i64` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
//! | [`float`] | `f64` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
//! | [`time`] | [`Timestamp`] | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
//! | [`string`] | `String` | `eq`, `is_in` |
//! | [`boolean`] | `bool` | `eq`, `is_in` |

use std::marker::PhantomData;

use crate::engine::path::Field;
use crate::{DataType, Timestamp};

/// The name of an attribute to read as type `T`.
///
/// A text converts into one. Obtain one with a fixed type from the functions
/// of this [module](self).
#[derive(Clone, Debug)]
pub struct Selector<T> {
    pub(crate) field: Field,
    kind: PhantomData<fn() -> T>,
}

/// The name of an attribute to add to the result.
///
/// A text or a [`Selector`] converts into one.
#[derive(Clone, Debug)]
pub struct OutputSelector {
    pub(crate) field: Field,
}

impl<S: Into<String>> From<S> for OutputSelector {
    fn from(name: S) -> Self {
        let field = Field {
            name: name.into(),
            data_type: None,
            typed: false,
        };
        Self { field }
    }
}

macro_rules! selectors {
    ($($name:ident: $type:ty => $data_type:ident,)+) => {$(
        #[doc = concat!("Selects the declarations of type [`DataType::", stringify!($data_type), "`].")]
        pub fn $name(name: impl Into<String>) -> Selector<$type> {
            Selector {
                field: Field {
                    name: name.into(),
                    data_type: Some(DataType::$data_type),
                    typed: true,
                },
                kind: PhantomData,
            }
        }

        // One implementation for each type keeps attribute types inferable.
        impl<S: Into<String>> From<S> for Selector<$type> {
            fn from(name: S) -> Self {
                let mut selector = $name(name);
                selector.field.typed = false;
                selector
            }
        }

        impl From<Selector<$type>> for OutputSelector {
            fn from(selector: Selector<$type>) -> Self {
                let field = selector.field;
                Self { field }
            }
        }
    )+};
}

selectors! {
    integer: i64 => Integer,
    float: f64 => Float,
    boolean: bool => Boolean,
    string: String => String,
    time: Timestamp => Time,
}
