//! Reverse a stored function while preserving source order.
//!
//! For `f: X → Y`, the fibre at `y` contains every `x` with `f(x) = y`.
//! Two consecutive offsets delimit that fibre. Repeated offsets encode
//! empty fibres. When `X` is already grouped in target order, the offset
//! range indexes `X` directly and no member array is needed.

use std::io;
use std::ops::Range;
use std::path::Path;

use super::column::{Column, invalid};
use super::key::Keys;

/// The fibres of one function, as offsets into a permutation of X. If X
/// is already sorted by f, the permutation is the identity and is not
/// stored: each fibre is a range of X.
pub(crate) struct Fibres {
    offsets: Column<u32>,
    members: Option<Column<u32>>,
}

impl Fibres {
    /// Writes the fibres of `f` (images into a set of size `codomain`).
    pub(crate) fn write(dir: &Path, name: &str, f: &[u32], codomain: usize) -> io::Result<()> {
        let mut offsets = vec![0u32; codomain + 1];
        for &y in f {
            offsets[y as usize + 1] += 1;
        }
        for i in 1..offsets.len() {
            offsets[i] += offsets[i - 1];
        }
        Column::write(&dir.join(format!("{name}.offsets")), &offsets)?;
        if !f.is_sorted() {
            // Stable counting sort keeps X's order inside each fibre.
            let mut next = offsets[..codomain].to_vec();
            let mut members = vec![0u32; f.len()];
            for (x, &y) in f.iter().enumerate() {
                members[next[y as usize] as usize] = x as u32;
                next[y as usize] += 1;
            }
            Column::write(&dir.join(format!("{name}.members")), &members)?;
        }
        Ok(())
    }

    /// Maps the offsets and an optional permutation of the source keys.
    ///
    /// A missing member file denotes the identity permutation. [`Self::check`]
    /// can verify that assumption against the forward column.
    pub(crate) fn open(dir: &Path, name: &str) -> io::Result<Self> {
        let offsets = Column::open(&dir.join(format!("{name}.offsets")))?;
        let path = dir.join(format!("{name}.members"));
        let members = if path.exists() {
            Some(Column::open(&path)?)
        } else {
            None
        };
        Ok(Self { offsets, members })
    }

    /// The positions `start..end` of f⁻¹(y) in the fibre order: in X
    /// itself if X is sorted by f, otherwise in the stored permutation.
    #[inline]
    pub(crate) fn span(&self, y: u32) -> Range<usize> {
        let offsets = self.offsets.as_slice();
        offsets[y as usize] as usize..offsets[y as usize + 1] as usize
    }

    /// Checks that these are the fibres of `f` into a set of `codomain`
    /// elements: offsets cover X once, in order, and every member x of the
    /// fibre of y has f(x) = y, in the order of X. Without a stored
    /// permutation the fibres must be ranges of X.
    pub(crate) fn check(&self, f: &[u32], codomain: usize, path: &Path) -> io::Result<()> {
        let offsets = self.offsets.as_slice();
        if offsets.len() != codomain + 1 {
            return Err(invalid(path, "wrong number of fibre offsets"));
        }
        if offsets[0] != 0 || offsets[codomain] as usize != f.len() || !offsets.is_sorted() {
            return Err(invalid(path, "fibre offsets do not cover the set in order"));
        }
        let members = self.members();
        if members.is_some_and(|m| m.len() != f.len()) {
            return Err(invalid(path, "fibre permutation of wrong length"));
        }
        for y in 0..codomain {
            let span = self.span(y as u32);
            let mut previous = None;
            for k in span {
                let x = members.map_or(k as u32, |m| m[k]);
                if f.get(x as usize) != Some(&(y as u32)) || previous.is_some_and(|p| p >= x) {
                    return Err(invalid(path, "fibre does not match its function"));
                }
                previous = Some(x);
            }
        }
        Ok(())
    }

    /// The stored permutation, if X is not sorted by f.
    #[inline]
    pub(crate) fn members(&self) -> Option<&[u32]> {
        self.members.as_ref().map(Column::as_slice)
    }

    /// The members of f⁻¹(y).
    #[inline]
    pub(crate) fn get<X>(&self, y: u32) -> Keys<'_, X> {
        let offsets = self.offsets.as_slice();
        let (start, end) = (offsets[y as usize], offsets[y as usize + 1]);
        Keys::new(start..end, self.members())
    }
}
