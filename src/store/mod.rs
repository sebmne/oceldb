//! The files of a log and the only code that writes them.
//!
//! A log is a directory of flat columns, which are mapped into memory. This
//! module knows how a file is laid out and nothing about what is in it. The
//! [`Log`](crate::algebra::Log) opens the files as sets and functions, and
//! everything else asks the log.
//!
//! # Format
//!
//! The records of a set have the numbers `0, 1, 2, …` in the order given
//! below. A function `f: X → Y` between two sets is a family of files:
//!
//! ```text
//! f            f(x) for each x                                  [u32]
//! f.offsets    where the fibre of each y starts, and the end    [u32]
//! f.members    the elements of X, one fibre after the other     [u32]
//! f.g          another function g on X, in the order of f.members
//! ```
//!
//! If X is sorted by f, each fibre is a range of X itself. Then there are
//! no members. The names of the sets are those of `docs/ocel.md`.
//!
//! ```text
//! log/
//!   manifest                  format version
//!   activities/               set A
//!     name.offsets name.bytes   name: A → S
//!     name.index                name⁻¹, a hash table
//!   otypes/                   set T, like activities/
//!   qualifiers/               set Q, like activities/
//!   events/                   set E, sorted by time, then input order
//!     id.offsets id.bytes       eid: E → S
//!     id.index                  eid⁻¹
//!     time                      time: E → I                     [i64]
//!     activity.*                activity: E → A
//!     rank                      place among the events of its activity [u32]
//!   objects/                  set O, sorted by type, then input order
//!     id.* id.index             oid: O → S and its inverse
//!     otype.*                   otype: O → T, sorted
//!   links/                    set L, sorted by event, then input order
//!     event.*                   event: L → E, sorted
//!     object.* object.event     object: L → O
//!     qualifier                 q: L → Q ⊔ {⊥}                  [u32], ⊥ = u32::MAX
//!   relations/                set R, sorted by source, then input order
//!     source.*                  source: R → O, sorted
//!     target.* target.source    target: R → O
//!     qualifier                 q: R → Q ⊔ {⊥}                  [u32]
//!   event_fields/             set F_E, sorted by owner, then declaration
//!     name.offsets name.bytes   name: F_E → S (unique per owner)
//!     owner.*                   owner_E: F_E → A, sorted
//!     type                      type_E: F_E → DataType          [u8]
//!     start                     first slot of the field's values [u32]
//!   event_values/             set V, as slots: start of the field + rank
//!     integer float boolean time string.*   one column per data type
//!     <type>.present            which slots have a value        [u64 bitmap]
//!   object_fields/            set F_O, like event_fields/, but instead of start
//!     shift                     slot − h, wrapping              [u32]
//!     words                     first word of the field in object_values/occupied,
//!                               or ⊥ if every object has an entry in starts [u32]
//!     base                      first history of the field in starts [u64]
//!   object_values/            set H, sorted by field, object, time, then input order
//!     object                    forObject: H → O                [u32]
//!     field.*                   objectField: H → F_O, sorted
//!     at                        at: H → I ⊔ {−∞}                [i64], −∞ = i64::MIN
//!     <type columns>            as in event_values/, slot = h + shift
//!     starts                    where each history starts, and the end [u32]
//!     occupied                  which objects of the type have a history [u64 bitmap]
//!     before                    set bits before each word of the field [u32]
//! ```
//!
//! | File        | Role                                              |
//! |-------------|---------------------------------------------------|
//! | `disk.rs`   | mapped files and all `unsafe` operations          |
//! | `column.rs` | `Column<T>` and `Strings`                         |
//! | `values.rs` | `Values`: one column per data type                |
//! | `index.rs`  | `NameIndex`: finds a name                         |
//! | `build/`    | `OCELBuilder`: the only code that writes a log    |

mod build;
mod column;
mod disk;
mod index;
mod values;

use std::fs;
use std::io;
use std::path::Path;

pub(crate) use build::Findings;
pub use build::{BuildError, OCELBuilder};
pub(crate) use column::{Column, Strings, invalid};
#[cfg(any(feature = "json", feature = "xml"))]
pub(crate) use disk::Mapped;
pub(crate) use index::NameIndex;
pub(crate) use values::Values;

/// Identifies the complete native format, including index probe rules.
///
/// Change the version when a reader would interpret any existing column
/// differently, even if widths and filenames stay the same.
const MANIFEST: &str = "oceldb 3\n";

/// Enables cross-column checks and UTF-8 validation with debug assertions.
///
/// All builds check the manifest and structural constraints such as file
/// alignment, matching column lengths and field type tags. Other invariants
/// depend on the writer and on file immutability. See [`disk`].
pub(crate) const VERIFY: bool = cfg!(debug_assertions);

/// Marks an absent optional position, such as a link without qualifier.
pub(crate) const NONE: u32 = u32::MAX;

/// Refuses a directory that is no log of this format.
pub(crate) fn check_format(dir: &Path) -> io::Result<()> {
    let manifest = dir.join("manifest");
    match fs::read_to_string(&manifest)? == MANIFEST {
        true => Ok(()),
        false => Err(invalid(
            &manifest,
            "not an oceldb store of format version 3",
        )),
    }
}
