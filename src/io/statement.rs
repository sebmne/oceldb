//! The language between the exchange formats and the log.
//!
//! A reader translates its file into a stream of [`Statement`]s and hands
//! each one to the [`Loader`](super::loader::Loader) at once. So it holds one
//! record at a time, however large the file is.
//!
//! A statement repeats what the file says and judges nothing. Timestamps and
//! data types are still text and values are [`Raw`]. The loader decides what
//! is valid.
//!
//! Every statement can be understood without the ones before it. A value
//! names its record and the type of that record, for example. So a format can
//! give values and links next to their record, as JSON does, or in tables of
//! their own, as SQLite does. Two rules remain for the order.
//!
//! - All declarations come before all records. The declared data type decides
//!   how a value is read.
//! - Statements about one record keep the order of the file. It decides
//!   between assignments at the same time, for example.

/// One thing that a file says about its log.
#[derive(Clone, Copy, Debug)]
pub(super) enum Statement<'a> {
    /// A type exists. It can lack attributes and records.
    Type { kind: Kind, name: &'a str },
    /// The type `owner` has an attribute.
    Attribute {
        kind: Kind,
        owner: &'a str,
        name: &'a str,
        /// The name of the data type in OCEL 2.0, such as `integer`.
        data_type: &'a str,
    },
    /// An event took place.
    Event {
        id: &'a str,
        activity: &'a str,
        time: &'a str,
    },
    /// An object exists.
    Object { id: &'a str, otype: &'a str },
    /// An event, which has this activity, has a value.
    EventValue {
        event: &'a str,
        activity: &'a str,
        name: &'a str,
        value: Raw<'a>,
    },
    /// An object, which has this type, gets a value.
    ObjectValue {
        object: &'a str,
        otype: &'a str,
        name: &'a str,
        since: Since<'a>,
        value: Raw<'a>,
    },
    /// An object takes part in an event.
    Link {
        event: &'a str,
        object: &'a str,
        qualifier: Option<&'a str>,
    },
    /// One object relates to another.
    Relation {
        source: &'a str,
        target: &'a str,
        qualifier: Option<&'a str>,
    },
}

/// From when on the value of an object applies.
// Which variants a build uses depends on its format features.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Since<'a> {
    /// From the beginning, as the format defines it.
    Beginning,
    /// The file should give a time here, but does not.
    Missing,
    /// From this time on.
    Time(&'a str),
}

/// Whether a type is one of events or of objects. The two have separate
/// names.
#[derive(Clone, Copy, Debug)]
pub(super) enum Kind {
    Event,
    Object,
}

/// A value in the form in which the format has it.
// Which variants a build uses depends on its format features.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Raw<'a> {
    Text(&'a str),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    /// No value (an empty SQLite column, a JSON `null`).
    Null,
}
