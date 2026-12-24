//! What users of the query API write. The methods only describe a
//! [path](super::path). Nothing reads the log before `collect`.

pub mod binding;
mod condition;
pub mod field;
mod property;
mod shortcuts;
mod steps;

pub use condition::{Condition, Scalar, Values};
pub use steps::{EventVar, LinkVar, Log, ObjectVar, RelationVar, Steps};

pub use super::path::Scope;
