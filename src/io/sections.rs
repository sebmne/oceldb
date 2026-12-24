//! Decide in which pass to read a section of a JSON or XML file.
//!
//! Both formats have four sections: two with declarations and two with
//! records. The loader needs all declarations first, but a file can have its
//! sections in any order. If records come too early, the reader skips them
//! and reads the records in a second pass. They never wait in memory.

use super::statement::Kind;

/// Which sections were seen, and which pass this is.
#[derive(Default)]
pub(super) struct Sections {
    /// The declarations that were read, by [`Kind`].
    types: [bool; 2],
    /// Records were skipped in the first pass.
    skipped: bool,
    second: bool,
}

impl Sections {
    /// Whether to read the declarations of this kind, which come next.
    pub(super) fn read_types(&mut self, kind: Kind) -> bool {
        self.types[kind as usize] = true;
        !self.second
    }

    /// Whether to read a section of records, which comes next.
    pub(super) fn read_records(&mut self) -> bool {
        if self.second {
            return true;
        }
        // The second pass reads all records. Once it is needed, the first one
        // must not read any, or they would be read twice.
        self.skipped |= self.types != [true; 2];
        !self.skipped
    }

    /// Whether to report unknown content, which both passes come across.
    pub(super) fn report_unknown(&self) -> bool {
        !self.second
    }

    /// Ends the first pass. Returns whether a second one is needed.
    pub(super) fn start_second_pass(&mut self) -> bool {
        self.second = true;
        self.skipped
    }
}
