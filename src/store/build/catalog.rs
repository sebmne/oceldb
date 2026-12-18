//! Intern names that must be resolved while rows are still arriving.
//!
//! Activity, type, field and qualifier names stay in memory for the build.
//! Their cost follows the number and length of distinct names. IDs instead
//! travel with the externally sorted rows.

use std::collections::HashMap;

use super::BuildError;
use crate::DataType;

/// Field declarations in declaration order.
#[derive(Default)]
pub(crate) struct FieldDecls {
    pub(crate) owner: Vec<u32>,
    pub(crate) name: Vec<String>,
    pub(crate) data_type: Vec<DataType>,
    /// owner → name → declaration index.
    find: HashMap<u32, HashMap<String, usize>>,
}

impl FieldDecls {
    /// Declares a field. Declaring it again with the same type is a no-op.
    pub(crate) fn declare(
        &mut self,
        owner: u32,
        name: &str,
        data_type: DataType,
    ) -> Result<(), BuildError> {
        let by_name = self.find.entry(owner).or_default();
        if let Some(&i) = by_name.get(name) {
            return if self.data_type[i] == data_type {
                Ok(())
            } else {
                Err(BuildError::TypeMismatch(name.to_owned()))
            };
        }
        by_name.insert(name.to_owned(), self.owner.len());
        self.owner.push(owner);
        self.name.push(name.to_owned());
        self.data_type.push(data_type);
        Ok(())
    }

    /// Returns the input declaration index before the owner-based reorder.
    #[inline]
    pub(crate) fn get(&self, owner: u32, name: &str) -> Option<usize> {
        self.find.get(&owner)?.get(name).copied()
    }

    /// Stored order (by owner, stable) and each declaration's stored position.
    pub(crate) fn order(&self) -> (Vec<usize>, Vec<u32>) {
        let mut order: Vec<usize> = (0..self.owner.len()).collect();
        order.sort_by_key(|&i| self.owner[i]);
        let mut pos = vec![0u32; order.len()];
        for (p, &i) in order.iter().enumerate() {
            pos[i] = p as u32;
        }
        (order, pos)
    }
}

/// Names in order of first mention, each with its position.
#[derive(Default)]
pub(crate) struct Catalog {
    pub(crate) names: Vec<String>,
    pos: HashMap<String, u32>,
}

impl Catalog {
    /// Reuses the original position or assigns the next one on first mention.
    pub(crate) fn intern(&mut self, name: &str) -> u32 {
        if let Some(&pos) = self.pos.get(name) {
            return pos;
        }
        let pos = self.names.len() as u32;
        self.names.push(name.to_owned());
        self.pos.insert(name.to_owned(), pos);
        pos
    }

    /// Borrows the interned text in position order for the column writer.
    pub(crate) fn strs(&self) -> Vec<&str> {
        self.names.iter().map(String::as_str).collect()
    }
}
