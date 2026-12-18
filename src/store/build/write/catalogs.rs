//! The small sets the builder kept in memory: names, qualifiers, fields.

use std::io;
use std::path::{Path, PathBuf};

use super::super::catalog::{Catalog, FieldDecls};
use crate::store::attrs::{Fields, encode};
use crate::store::column::Strings;
use crate::store::fibre::Fibres;
use crate::store::index::NameIndex;

/// Creates `dir/name`.
pub(super) fn mkdir(dir: &Path, name: &str) -> io::Result<PathBuf> {
    let d = dir.join(name);
    std::fs::create_dir(&d)?;
    Ok(d)
}

/// Writes a set of distinct names as `set/name.*` and `set/name.index`,
/// and returns the set's directory.
pub(super) fn names(dir: &Path, set: &str, names: &[&str]) -> io::Result<PathBuf> {
    let d = mkdir(dir, set)?;
    Strings::write(&d, "name", names.iter().copied())?;
    NameIndex::write(&d.join("name.index"), names)?;
    Ok(d)
}

/// The qualifiers of links and relations as one set: those of links in
/// order of first mention, then those only relations have.
pub(super) struct Qualifiers {
    pub(super) names: Catalog,
    /// Position in `names` of each link qualifier.
    pub(super) of_links: Vec<u32>,
    /// Position in `names` of each relation qualifier.
    pub(super) of_relations: Vec<u32>,
}

impl Qualifiers {
    /// Builds one dictionary and a translation table for each input catalogue.
    ///
    /// Link and relation qualifiers are interned separately during ingestion.
    /// Reusing a name across both kinds must yield the same stored position.
    pub(super) fn merge(links: &Catalog, relations: &Catalog) -> Self {
        let mut names = Catalog::default();
        let of_links = links.names.iter().map(|q| names.intern(q)).collect();
        let of_relations = relations.names.iter().map(|q| names.intern(q)).collect();
        Self {
            names,
            of_links,
            of_relations,
        }
    }
}

/// Writes the fields in stored order as `set/`, and their fibres over the
/// owners, of which there are as many as `owners` has names, next to the
/// owners in `owner_set/`.
pub(super) fn fields(
    dir: &Path,
    set: &str,
    decls: &FieldDecls,
    owner_set: &str,
    owners: &Catalog,
) -> io::Result<()> {
    let (order, _) = decls.order();
    let d = mkdir(dir, set)?;
    let names: Vec<&str> = order.iter().map(|&i| decls.name[i].as_str()).collect();
    let owner: Vec<u32> = order.iter().map(|&i| decls.owner[i]).collect();
    let types: Vec<u8> = order.iter().map(|&i| encode(decls.data_type[i])).collect();
    Fields::write(&d, &names, &owner, &types)?;
    Fibres::write(&dir.join(owner_set), "fields", &owner, owners.names.len())
}
