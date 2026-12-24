//! Domain handles and iterators over a log.
//!
//! A handle combines a borrowed log with a key of the appropriate sort.
//! Every method asks the [`Log`](crate::algebra::Log) of the algebra. The
//! API adds nothing but names that need no mathematics.
//!
//! | File          | Set in the model | Handle and sequence     |
//! |---------------|------------------|-------------------------|
//! | `activity.rs` | A                | `Activity`, `Activities`|
//! | `otype.rs`    | T                | `OType`, `OTypes`       |
//! | `field.rs`    | F_E, F_O         | `Field`, `Fields`       |
//! | `event.rs`    | E                | `Event`, `Events`       |
//! | `object.rs`   | O                | `Object`, `Objects`     |
//! | `link.rs`     | L                | `Link`, `Links`         |
//! | `relation.rs` | R                | `Relation`, `Relations` |
//! | `values.rs`   | V, H             | `Values`, `History`     |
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
mod traits;
mod values;

pub use activity::{Activities, Activity};
pub use event::{Event, Events};
pub use field::{Field, FieldError, FieldKey, Fields};
pub use link::{Link, Links};
pub use object::{Object, Objects};
pub use otype::{OType, OTypes};
pub use relation::{Direction, Relation, Relations};
pub use values::{History, Values};
