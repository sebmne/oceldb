//! How logs and models print.
//!
//! `table.rs` draws the tables. Each other file implements `Display` for one
//! kind of value and only decides which tables and columns it has.

mod log;
mod ocdfg;
mod table;
