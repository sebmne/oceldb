//! Fills the tables from their files.

use std::io;
use std::path::{Path, PathBuf};

use bytemuck::Pod;
use tempfile::TempDir;

use super::{MANIFEST, VERIFY, check, invalid};
use crate::DataType;
use crate::store::Store;
use crate::store::column::{Column, Lists, Ranges, Stored};
use crate::store::mapped::{Mapped, Strings};
use crate::store::names::Names;
use crate::store::row::Row;
use crate::store::tables::{Changes, Events, Fields, Links, Objects, Relations};
use crate::store::values::{EventValues, ObjectValues, Slots};

impl Store {
    /// Maps the files of a log. They have to stay as they are until the
    /// store is dropped, see [`OCEL::open`](crate::OCEL::open).
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        let manifest = dir.join("manifest");
        if std::fs::read_to_string(&manifest)? != MANIFEST {
            let why = "not an oceldb store of format version 3";
            return Err(invalid(&manifest, why));
        }
        let table = |name: &str| Folder(dir.join(name));
        let activities = table("activities").names("name")?;
        let otypes = table("otypes").names("name")?;
        let events = events(&table("events"), activities.len())?;
        let objects = objects(&table("objects"), otypes.len())?;
        let event_fields = fields(&table("event_fields"), activities.len())?;
        let object_fields = fields(&table("object_fields"), otypes.len())?;
        let store = Self {
            qualifiers: table("qualifiers").names("name")?,
            links: links(&table("links"), events.id.len(), objects.id.len())?,
            relations: relations(&table("relations"), objects.id.len())?,
            changes: changes(&table("object_values"), object_fields.len())?,
            event_values: EventValues {
                start: table("event_fields").map("start", event_fields.len())?,
                rank: table("events").map("rank", events.id.len())?,
                slots: slots(&table("event_values"))?,
            },
            object_values: object_values(
                &table("object_fields"),
                &table("object_values"),
                object_fields.len(),
            )?,
            activities,
            otypes,
            events,
            objects,
            event_fields,
            object_fields,
            _temporary: None,
        };
        if VERIFY {
            check::check(&store, dir)?;
        }
        Ok(store)
    }

    /// Like [`Self::open`], for a log that is deleted when it is dropped.
    pub(crate) fn open_temporary(dir: TempDir) -> io::Result<Self> {
        let mut store = Self::open(dir.path())?;
        store._temporary = Some(dir);
        Ok(store)
    }
}

fn events(dir: &Folder, activities: usize) -> io::Result<Events> {
    let id = dir.names("id")?;
    Ok(Events {
        time: dir.column("time", id.len())?,
        activity: dir.column("activity", id.len())?,
        by_activity: dir.lists("activity", activities, id.len())?,
        id,
    })
}

fn objects(dir: &Folder, otypes: usize) -> io::Result<Objects> {
    let id = dir.names("id")?;
    Ok(Objects {
        otype: dir.column("otype", id.len())?,
        by_otype: dir.ranges("otype", otypes, id.len())?,
        id,
    })
}

fn links(dir: &Folder, events: usize, objects: usize) -> io::Result<Links> {
    let count = dir.count("event")?;
    Ok(Links {
        event: dir.column("event", count)?,
        object: dir.column("object", count)?,
        qualifier: dir.column("qualifier", count)?,
        by_event: dir.ranges("event", events, count)?,
        by_object: dir.lists("object", objects, count)?,
        event_by_object: dir.map("object.event", count)?,
    })
}

fn relations(dir: &Folder, objects: usize) -> io::Result<Relations> {
    let count = dir.count("source")?;
    Ok(Relations {
        source: dir.column("source", count)?,
        target: dir.column("target", count)?,
        qualifier: dir.column("qualifier", count)?,
        by_source: dir.ranges("source", objects, count)?,
        by_target: dir.lists("target", objects, count)?,
        source_by_target: dir.map("target.source", count)?,
    })
}

fn fields<K: Row, F: Row>(dir: &Folder, owners: usize) -> io::Result<Fields<K, F>> {
    let names = dir.strings("name")?;
    Ok(Fields {
        owner: dir.column("owner", names.len())?,
        by_owner: dir.ranges("owner", owners, names.len())?,
        data_type: dir.column("type", names.len())?,
        names,
    })
}

fn changes(dir: &Folder, fields: usize) -> io::Result<Changes> {
    let count = dir.count("field")?;
    Ok(Changes {
        object: dir.column("object", count)?,
        field: dir.column("field", count)?,
        time: dir.column("at", count)?,
        by_field: dir.ranges("field", fields, count)?,
    })
}

fn object_values(fields: &Folder, values: &Folder, count: usize) -> io::Result<ObjectValues> {
    let occupied: Mapped<u64> = Mapped::open(&values.file("occupied"))?;
    let starts: Mapped<_> = Mapped::open(&values.file("starts"))?;
    if starts.is_empty() {
        return Err(invalid(&values.file("starts"), "no end"));
    }
    Ok(ObjectValues {
        base: fields.map("base", count)?,
        words: fields.map("words", count)?,
        shift: fields.map("shift", count)?,
        before: values.map("before", occupied.len())?,
        occupied,
        starts,
        slots: slots(values)?,
    })
}

fn slots(dir: &Folder) -> io::Result<Slots> {
    let mut slots = Slots {
        integer: Mapped::open(&dir.file("integer"))?,
        float: Mapped::open(&dir.file("float"))?,
        boolean: Mapped::open(&dir.file("boolean"))?,
        string: dir.strings("string")?,
        time: Mapped::open(&dir.file("time"))?,
        present: Vec::new(),
    };
    for t in DataType::ALL {
        let words = slots.len(t).div_ceil(64);
        slots.present.push(dir.map(&format!("{t}.present"), words)?);
    }
    Ok(slots)
}

/// The directory of one table.
pub(super) struct Folder(pub(super) PathBuf);

impl Folder {
    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Maps a file with this many values.
    fn map<T: Pod>(&self, name: &str, count: usize) -> io::Result<Mapped<T>> {
        let path = self.file(name);
        let values = Mapped::open(&path)?;
        match values.len() == count {
            true => Ok(values),
            false => Err(invalid(&path, "wrong number of values")),
        }
    }

    /// The number of rows in a column of row numbers.
    fn count(&self, name: &str) -> io::Result<usize> {
        Ok(Mapped::<u32>::open(&self.file(name))?.len())
    }

    fn column<R: Row, V: Stored>(&self, name: &str, rows: usize) -> io::Result<Column<R, V>> {
        let values = self.map(name, rows)?;
        match values.iter().all(|&value| V::is_valid(value)) {
            true => Ok(Column::new(values)),
            false => Err(invalid(&self.file(name), "unknown value")),
        }
    }

    /// The offsets of a column that its table is sorted by.
    fn ranges<K: Row, R: Row>(
        &self,
        by: &str,
        keys: usize,
        rows: usize,
    ) -> io::Result<Ranges<K, R>> {
        self.offsets(by, keys, R::at(rows as u32)).map(Ranges::new)
    }

    /// The offsets of any other column, and the rows in their order.
    fn lists<K: Row, R: Row>(&self, by: &str, keys: usize, rows: usize) -> io::Result<Lists<K, R>> {
        let offsets = self.offsets(by, keys, rows as u32)?;
        let rows = self.map(&format!("{by}.members"), rows)?;
        Ok(Lists::new(offsets, rows))
    }

    /// Where each group starts, and where the last one ends.
    fn offsets<T: Pod + PartialEq>(&self, by: &str, keys: usize, end: T) -> io::Result<Mapped<T>> {
        let name = format!("{by}.offsets");
        let offsets = self.map(&name, keys + 1)?;
        match (offsets.first(), offsets.last()) == (Some(&T::zeroed()), Some(&end)) {
            true => Ok(offsets),
            false => Err(invalid(
                &self.file(&name),
                "the groups do not cover the table",
            )),
        }
    }

    pub(super) fn strings(&self, name: &str) -> io::Result<Strings> {
        let path = self.file(&format!("{name}.offsets"));
        let text = Mapped::open(&self.file(&format!("{name}.bytes")))?;
        Strings::new(Mapped::open(&path)?, text).map_err(|why| invalid(&path, why))
    }

    /// Texts with the table that finds them.
    fn names<R: Row>(&self, name: &str) -> io::Result<Names<R>> {
        let path = self.file(&format!("{name}.index"));
        let slots = Mapped::<u32>::open(&path)?;
        if !slots.len().is_power_of_two() {
            return Err(invalid(&path, "table size is not a power of two"));
        }
        let names = Names::new(self.strings(name)?, slots);
        match VERIFY.then(|| check::names(&names)).flatten() {
            Some(why) => Err(invalid(&path, why)),
            None => Ok(names),
        }
    }
}
