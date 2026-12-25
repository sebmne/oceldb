//! Domain handles and iterators over a log.
//!
//! A handle is a borrowed log and the number of a row. Every method reads
//! the columns of the [`Store`](crate::store::Store).
//!
//! | File          | Table of the store              | Handle and sequence     |
//! |---------------|---------------------------------|-------------------------|
//! | `activity.rs` | `activities`                    | `Activity`, `Activities`|
//! | `otype.rs`    | `otypes`                        | `OType`, `OTypes`       |
//! | `field.rs`    | `event_fields`, `object_fields` | `Field`, `Fields`       |
//! | `event.rs`    | `events`                        | `Event`, `Events`       |
//! | `object.rs`   | `objects`                       | `Object`, `Objects`     |
//! | `link.rs`     | `links`                         | `Link`, `Links`         |
//! | `relation.rs` | `relations`                     | `Relation`, `Relations` |
//! | `values.rs`   | `changes`                       | `Values`, `History`     |
//! | `trace.rs`    | `links`                         | `Trace`                 |
//!
//! `traits.rs` gives the handles `Debug`, and equality
//! and hashing by identity. `crate::display` prints the sequences
//! and the log as tables.

mod activity;
mod event;
mod field;
mod link;
mod object;
mod otype;
mod relation;
mod trace;
mod traits;
mod values;

pub use activity::{Activities, Activity};
pub use event::{Event, Events};
pub use field::{Field, FieldError, FieldKey, Fields};
pub use link::{Link, Links};
pub use object::{Object, Objects};
pub use otype::{OType, OTypes};
pub use relation::{Direction, Relation, Relations};
pub use trace::Trace;
pub use values::{History, Values};
