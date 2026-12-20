//! How logs and models print.
//!
//! `table.rs` draws the tables. Each other file implements `Display` for one
//! kind of value and only decides which tables and columns it has.
//! `dot.rs` writes models as graphs for Graphviz.

mod dfg;
mod dot;
mod involvement;
mod log;
mod table;
mod tree;
