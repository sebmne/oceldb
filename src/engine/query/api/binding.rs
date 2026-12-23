//! Typed names for records retained by `Traversal::bind`.
//!
//! Use `.bind("payment")` to include the payment columns in the result.
//! To refer to the payment in later filters, create a handle with
//! `let payment = binding::event("payment");` and pass it to `.bind(payment)`.
//! A subsequent `.filter(|e| e.time().gt(payment.time()))` compares the
//! current event to that payment, including inside a relative path.
//!
//! Chain [`Binding::include`] on an event or [`Binding::include_at`] on
//! an object before calling `bind`. The resulting [`BindingSpec`] owns
//! its name and field requests. The original handle remains [`Copy`].
//! Each requested name must be unique within its binding, including the
//! standard columns. Both missing and undeclared values produce Arrow nulls.
//!
//! A handle identifies a role by name and sort within each traversal.
//! It can be reused across queries. A missing or mismatched binding is
//! reported as [`InvalidPlan`](crate::QueryError::InvalidPlan) on execution.

use std::marker::PhantomData;

use super::field::OutputSelector;
use super::{EventVar, LinkVar, ObjectVar, RelationVar, Scalar};
use crate::Timestamp;
use crate::query::logical::{Included, Sort, expr::RoleRef};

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

/// An owned binding with additional output columns in request order.
/// Build one with [`Binding::include`] or [`Binding::include_at`].
/// The original handle remains available for later predicates.
#[derive(Clone, Debug)]
#[must_use = "pass the specification to bind() to include its columns"]
pub struct BindingSpec<S> {
    pub(super) name: String,
    pub(super) fields: Vec<Included>,
    kind: PhantomData<fn() -> S>,
}

impl Binding<'_, EventVar> {
    /// Appends a nullable attribute after this event's standard columns.
    /// Use a typed selector for a name with several declared types.
    pub fn include(self, field: impl Into<OutputSelector>) -> BindingSpec<EventVar> {
        self.into_spec().include(field)
    }
}

impl BindingSpec<EventVar> {
    /// Appends another event attribute to the output.
    pub fn include(mut self, field: impl Into<OutputSelector>) -> Self {
        let field = field.into();
        self.fields.push(Included {
            name: field.name,
            data_type: field.data_type,
            at: None,
        });
        self
    }
}

impl Binding<'_, ObjectVar> {
    /// Appends the object's attribute as of a timestamp or a previously
    /// bound event's time, for example `order.include_at("status", payment.time())`.
    pub fn include_at(
        self,
        field: impl Into<OutputSelector>,
        time: impl Into<Scalar<'static, Timestamp>>,
    ) -> BindingSpec<ObjectVar> {
        self.into_spec().include_at(field, time)
    }
}

impl BindingSpec<ObjectVar> {
    /// Appends another object attribute as of the specified instant.
    pub fn include_at(
        mut self,
        field: impl Into<OutputSelector>,
        time: impl Into<Scalar<'static, Timestamp>>,
    ) -> Self {
        let field = field.into();
        self.fields.push(Included {
            name: field.name,
            data_type: field.data_type,
            at: Some(time.into().time_source()),
        });
        self
    }
}

/// An output name, handle or specification matching the current role.
///
/// Strings are accepted for every role. Typed handles keep the compiler
/// check that a binding and the current position have the same kind.
pub trait IntoBinding<S> {
    /// Returns the name owned by the traversal.
    fn into_name(self) -> String;

    /// Transfers the name and any requested columns to the traversal.
    fn into_spec(self) -> BindingSpec<S>
    where
        Self: Sized,
    {
        BindingSpec {
            name: self.into_name(),
            fields: Vec::new(),
            kind: PhantomData,
        }
    }
}

impl<S> IntoBinding<S> for BindingSpec<S> {
    fn into_name(self) -> String {
        self.name
    }

    fn into_spec(self) -> Self {
        self
    }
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
