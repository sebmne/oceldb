//! Typed names for records retained by `Traversal::bind`.
//!
//! Use `.bind("payment")` to include the payment columns in the result.
//! To refer to the payment in later filters, create a handle with
//! `let payment = binding::event("payment");` and pass it to `.bind(payment)`.
//! A subsequent `.filter(|e| e.time().gt(payment.time()))` compares the
//! current event to that payment, including inside a relative path.
//!
//! A handle identifies a role by name and sort within each traversal.
//! It can be reused across queries. A missing or mismatched binding is
//! reported as [`InvalidPlan`](crate::QueryError::InvalidPlan) on execution.

use std::marker::PhantomData;

use super::{EventVar, LinkVar, ObjectVar, RelationVar};
use crate::query::logical::{Sort, expr::RoleRef};

/// A name borrowed for as long as the handle is in use. The marker `S`
/// determines which properties are available and where the handle can bind.
#[derive(Clone, Copy, Debug)]
pub struct Binding<'n, S> {
    name: &'n str,
    kind: PhantomData<fn() -> S>,
}

impl<'n, S> From<&'n str> for Binding<'n, S> {
    fn from(name: &'n str) -> Self {
        Self {
            name,
            kind: PhantomData,
        }
    }
}

/// An output name or a handle matching the role at the current position.
///
/// Strings are accepted for every role. Typed handles keep the compiler
/// check that a binding and the current position have the same kind.
pub trait IntoBinding<S> {
    /// Returns the name owned by the traversal.
    fn into_name(self) -> String;
}

impl<S, T: Into<String>> IntoBinding<S> for T {
    fn into_name(self) -> String {
        self.into()
    }
}

impl<S> IntoBinding<S> for Binding<'_, S> {
    fn into_name(self) -> String {
        self.name.to_owned()
    }
}

macro_rules! handle {
    ($name:ident, $marker:ident, $sort:ident) => {
        #[doc = concat!("Names a [`", stringify!($marker), "`] for use with `bind()` and later filters.")]
        pub fn $name(name: &str) -> Binding<'_, $marker> {
            name.into()
        }

        impl Binding<'_, $marker> {
            pub(super) fn reference(self) -> RoleRef {
                RoleRef::Named(self.name.into(), Sort::$sort)
            }
        }
    };
}

handle!(event, EventVar, Event);
handle!(object, ObjectVar, Object);
handle!(link, LinkVar, Link);
handle!(relation, RelationVar, Relation);
