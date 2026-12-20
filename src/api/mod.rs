//! Domain handles and iterators over the typed store.
//!
//! A handle combines a borrowed log with a key of the appropriate sort.
//! Link and relation handles also carry both endpoint keys. Keep column
//! addressing in the store so navigation preserves occurrence identity.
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
//! `value.rs` holds the data domains: `Value`, `DataType`, `Timestamp`,
//! `EffectiveTime`. `traits.rs` gives the handles `Debug`, and equality
//! and hashing by identity. `display.rs` prints the sequences
//! and the log as tables.

mod activity;
mod display;
mod event;
mod field;
mod link;
mod object;
mod otype;
mod relation;
mod traits;
mod value;
mod values;

pub use activity::{Activities, Activity};
pub use event::{Event, Events};
pub use field::{Field, FieldError, FieldKey, Fields};
pub use link::{Link, Links};
pub use object::{Object, Objects};
pub use otype::{OType, OTypes};
pub use relation::{Direction, Relation, Relations};
#[cfg(test)]
pub(crate) use value::civil_from_days;
pub use value::{DataType, EffectiveTime, Timestamp, Value};
pub use values::{History, Values};
