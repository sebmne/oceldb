//! Translate the tables of an OCEL 2.0 SQLite database into statements.
//!
//! ```text
//! event_map_type(ocel_type, ocel_type_map)      one row per event type
//! object_map_type(ocel_type, ocel_type_map)     one row per object type
//! event(ocel_id, ocel_type)
//! object(ocel_id, ocel_type)
//! event_<map>(ocel_id, ocel_time, <attribute>...)
//! object_<map>(ocel_id, ocel_time, <attribute>..., ocel_changed_field)
//! event_object(ocel_event_id, ocel_object_id, ocel_qualifier)
//! object_object(ocel_source_id, ocel_target_id, ocel_qualifier)
//! ```
//!
//! Each attribute occupies a column in its type's table. [`data_type`]
//! maps declared SQL types to OCEL types before any rows are read.
//!
//! Each non-NULL attribute cell in `object_<map>` contributes one
//! assignment at the row's time. Empty text is a value. NULL leaves a
//! field unchanged. The contents of `ocel_changed_field` do not matter.
//! If `ocel_time` is NULL or missing in such a table, the values hold from
//! the beginning, with a warning.
//! Times without zone are UTC, as SQLite's date functions read them.
//!
//! Rows are read in `rowid` order, so the file's order breaks ties, as
//! in the other formats. Every table is read as a stream.
//!
//! If invalid parts are skipped, a row or cell that cannot be read is left
//! out, and a missing table of a type or of relationships counts as empty.

use std::collections::HashMap;
use std::path::Path;

use fallible_streaming_iterator::FallibleStreamingIterator;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, Row};

use crate::io::loader::Loader;
use crate::io::report::{ImportError, Issue, Result};
use crate::io::sql_quote as quote;
use crate::io::statement::{Kind, Raw, Since, Statement};

/// Failures to access the database count as errors of the file as well.
fn syntax(error: impl std::fmt::Display) -> ImportError {
    ImportError::syntax(error)
}

/// The tables every log has, besides one per type.
const TABLES: [&str; 6] = [
    "event_map_type",
    "object_map_type",
    "event",
    "object",
    "event_object",
    "object_object",
];

/// The tables of [`TABLES`] that hold relationships.
const EDGES: [&str; 2] = ["event_object", "object_object"];

/// Reads a log from the SQLite database at `path`.
pub(super) fn read(path: &Path, loader: &mut Loader) -> Result {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let db = Connection::open_with_flags(path, flags).map_err(syntax)?;
    loader.zoneless_times_are_utc();
    let mut reader = Reader {
        db: &db,
        loader,
        missing: Vec::new(),
    };
    reader.check_tables()?;
    let events = reader.declare(Kind::Event)?;
    let objects = reader.declare(Kind::Object)?;
    reader.objects(&objects)?;
    reader.events(&events)?;
    reader.edges(
        "event_object",
        "ocel_event_id",
        "ocel_object_id",
        |event, object, qualifier| Statement::Link {
            event,
            object,
            qualifier,
        },
    )?;
    reader.edges(
        "object_object",
        "ocel_source_id",
        "ocel_target_id",
        |source, target, qualifier| Statement::Relation {
            source,
            target,
            qualifier,
        },
    )
}

/// A type and the columns of its table that hold attributes.
struct Type {
    name: String,
    /// `None` if the table is missing and that is skipped.
    table: Option<String>,
    /// Whether the table has a column for the time.
    timed: bool,
    attributes: Vec<String>,
}

/// Reads the tables of a read-only database row by row.
struct Reader<'a, 'l> {
    db: &'a Connection,
    loader: &'l mut Loader,
    /// Tables from [`EDGES`] that the file lacks.
    missing: Vec<&'static str>,
}

impl Reader<'_, '_> {
    /// Rejects missing required tables and reports unexpected tables.
    fn check_tables(&mut self) -> Result {
        let mut tables = Vec::new();
        let sql = "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name";
        let mut stmt = self.db.prepare(sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        while let Some(row) = rows.next().map_err(syntax)? {
            tables.push(row.get::<_, String>(0).map_err(syntax)?);
        }
        for table in TABLES {
            if !tables.iter().any(|t| t == table) {
                let error = syntax(format!("no table {table:?}"));
                if !EDGES.contains(&table) {
                    return Err(error);
                }
                self.loader.tolerate(error)?;
                self.missing.push(table);
            }
        }
        let maps = self.maps()?;
        for table in &tables {
            let known = TABLES.contains(&table.as_str())
                || maps.contains(table)
                || table.starts_with("sqlite_");
            if !known {
                self.loader
                    .issue(Issue::UnknownContent, || format!("table {table:?}"))?;
            }
        }
        Ok(())
    }

    /// The names of all type tables.
    fn maps(&self) -> Result<Vec<String>> {
        let sql = "SELECT 'event_' || ocel_type_map FROM event_map_type \
                   UNION ALL SELECT 'object_' || ocel_type_map FROM object_map_type";
        let mut stmt = self.db.prepare(sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        let mut maps = Vec::new();
        while let Some(row) = rows.next().map_err(syntax)? {
            // `declare` reports the ones that are not text.
            if let Ok(table) = text(row.get_ref(0).map_err(syntax)?) {
                maps.push(table.to_owned());
            }
        }
        Ok(maps)
    }

    /// Declares the types of a kind with their attributes.
    fn declare(&mut self, kind: Kind) -> Result<Vec<Type>> {
        let (map, prefix, reserved): (&str, &str, &[&str]) = match kind {
            Kind::Event => ("event_map_type", "event_", &["ocel_id", "ocel_time"]),
            Kind::Object => (
                "object_map_type",
                "object_",
                &["ocel_id", "ocel_time", "ocel_changed_field"],
            ),
        };
        let sql = format!("SELECT ocel_type, ocel_type_map FROM {map} ORDER BY rowid");
        let mut stmt = self.db.prepare(&sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        let mut types = Vec::new();
        let mut declared: Vec<(String, String)> = Vec::new();
        while let Some(row) = rows.next().map_err(syntax)? {
            let (name, table) = match both(row) {
                Ok((name, table)) => (name.to_owned(), format!("{prefix}{table}")),
                Err(error) => {
                    self.loader.tolerate(error)?;
                    continue;
                }
            };
            self.loader.add(Statement::Type { kind, name: &name })?;
            // The rows of a table count once, even if its type is listed twice.
            let is_same = |(n, t): &(String, String)| *n == name && t.eq_ignore_ascii_case(&table);
            if declared.iter().any(is_same) {
                continue;
            }
            declared.push((name.clone(), table.clone()));
            let sql = "SELECT name, type FROM pragma_table_info(?1) ORDER BY cid";
            let mut columns = self.db.prepare(sql).map_err(syntax)?;
            let mut cols = columns.query([&table]).map_err(syntax)?;
            let mut attributes = Vec::new();
            let (mut found, mut timed) = (false, false);
            while let Some(col) = cols.next().map_err(syntax)? {
                let column: String = col.get(0).map_err(syntax)?;
                // SQLite ignores the case of names.
                found |= column.eq_ignore_ascii_case("ocel_id");
                timed |= column.eq_ignore_ascii_case("ocel_time");
                if reserved.contains(&column.as_str()) {
                    continue;
                }
                let declared: String = col.get(1).map_err(syntax)?;
                self.loader.add(Statement::Attribute {
                    kind,
                    owner: &name,
                    name: &column,
                    data_type: data_type(&declared),
                })?;
                attributes.push(column);
            }
            if !found {
                let detail = format!("no table {table:?} with IDs for type {name:?}");
                self.loader.tolerate(syntax(detail))?;
            }
            types.push(Type {
                name,
                table: found.then_some(table),
                timed,
                attributes,
            });
        }
        Ok(types)
    }

    /// Copies the IDs of the base table (`event` or `object`) into the
    /// temporary table `sorted_<base>`, which finds them by type and ID.
    /// If `once` is set, it has only the first row with each ID.
    ///
    /// The file may have no index on them. A log can have hundreds of types,
    /// and each one would read the whole base table. The copy does not change
    /// the file, and no type table can have its name.
    fn sort_ids(&self, base: &str, once: bool) -> Result {
        // With GROUP BY, SQLite takes the type from the row with the minimum.
        let (position, group) = if once {
            ("min(rowid)", "GROUP BY ocel_id")
        } else {
            ("rowid", "")
        };
        let sql = format!(
            "CREATE TEMP TABLE sorted_{base} (ocel_type TEXT, ocel_id TEXT, position INTEGER, \
             PRIMARY KEY (ocel_type, ocel_id, position)) WITHOUT ROWID; \
             INSERT INTO sorted_{base} SELECT ocel_type, ocel_id, {position} FROM {base} \
             WHERE ocel_type IS NOT NULL AND ocel_id IS NOT NULL {group} ORDER BY 1, 2, 3;"
        );
        self.db.execute_batch(&sql).map_err(syntax)
    }

    /// Finds the rows of a type table for IDs that are not records of its
    /// type in the base table. Needs [`Self::sort_ids`].
    fn check_rows(&mut self, base: &str, table: &str, name: &str) -> Result {
        let extra = format!(
            "SELECT ocel_id FROM {} t WHERE NOT {}",
            quote(table),
            is_record(base)
        );
        let mut stmt = self.db.prepare(&extra).map_err(syntax)?;
        let mut rows = stmt.query([name]).map_err(syntax)?;
        while let Some(row) = rows.next().map_err(syntax)? {
            let id = text(row.get_ref(0).map_err(syntax)?);
            let id = id.map_or_else(|_| "an invalid ID".to_owned(), |id| format!("{id:?}"));
            let detail =
                format!("{table:?} has a row for {id}, which is no {base} of type {name:?}");
            self.loader.tolerate(syntax(detail))?;
        }
        Ok(())
    }

    /// Reads object identities independently of their attribute rows.
    ///
    /// An object without assignments may have no row in its type table.
    /// Within each table, row order resolves ties in effective time.
    fn objects(&mut self, types: &[Type]) -> Result {
        let sql = "SELECT ocel_id, ocel_type FROM object ORDER BY rowid";
        let mut stmt = self.db.prepare(sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        while let Some(row) = rows.next().map_err(syntax)? {
            match both(row) {
                Ok((id, otype)) => {
                    self.loader.add(Statement::Object { id, otype })?;
                }
                Err(error) => self.loader.tolerate(error)?,
            }
        }
        // Values of an object that was skipped must not go to the one that
        // has its ID.
        let skip = self.loader.skips_invalid();
        self.sort_ids("object", skip)?;
        // An object's values are all in its type's table, so reading the
        // tables one after another keeps their order. An object needs no
        // row: it may have no values.
        for t in types {
            let Some(table) = &t.table else { continue };
            self.check_rows("object", table, &t.name)?;
            // Otherwise, all rows have passed the check.
            let only = if skip {
                format!("WHERE {}", is_record("object"))
            } else {
                String::new()
            };
            let sql = format!(
                "SELECT {} FROM {} t {only} ORDER BY t.rowid",
                columns(t),
                quote(table)
            );
            let mut stmt = self.db.prepare(&sql).map_err(syntax)?;
            let name = rusqlite::params_from_iter(skip.then_some(&t.name));
            let mut rows = stmt.query(name).map_err(syntax)?;
            while let Some(r) = rows.next().map_err(syntax)? {
                self.object_values(r, t)?;
            }
        }
        Ok(())
    }

    /// Reads a row of an object type's table.
    fn object_values(&mut self, r: &Row<'_>, t: &Type) -> Result {
        let id = match text(r.get_ref(0).map_err(syntax)?) {
            Ok(id) => id,
            Err(error) => return self.loader.tolerate(error),
        };
        let since = match r.get_ref(1).map_err(syntax)? {
            ValueRef::Null => Since::Missing,
            time => match text(time) {
                Ok(time) => Since::Time(time),
                Err(_) => return self.loader.tolerate(no_time(id)),
            },
        };
        self.cells(r, t, |name, value| Statement::ObjectValue {
            object: id,
            otype: &t.name,
            name,
            since,
            value,
        })
    }

    /// Events, in the order of the `event` table: a type's rows are read
    /// alongside, joined to it, so that the file's order of events breaks
    /// ties of time as in the other formats.
    fn events(&mut self, types: &[Type]) -> Result {
        let db = self.db;
        self.sort_ids("event", false)?;
        let mut statements = Vec::new();
        for t in types {
            let Some(table) = &t.table else {
                statements.push(None);
                continue;
            };
            self.check_rows("event", table, &t.name)?;
            // SQLite keeps the order of tables around a CROSS JOIN, so it looks
            // up each row of the type in the sorted IDs and not the reverse.
            let sql = format!(
                "SELECT {}, b.position FROM {} t CROSS JOIN sorted_event b \
                 ON b.ocel_type = ?1 AND b.ocel_id = CAST(t.ocel_id AS TEXT) \
                 ORDER BY b.position",
                columns(t),
                quote(table)
            );
            statements.push(Some(db.prepare(&sql).map_err(syntax)?));
        }
        let mut cursors = Vec::new();
        for (stmt, t) in statements.iter_mut().zip(types) {
            cursors.push(match stmt {
                Some(stmt) => {
                    let mut rows = stmt.query([&t.name]).map_err(syntax)?;
                    rows.advance().map_err(syntax)?;
                    Some(rows)
                }
                None => None,
            });
        }
        let by_name: HashMap<&str, usize> = types
            .iter()
            .enumerate()
            .map(|(i, t)| (t.name.as_str(), i))
            .collect();

        let sql = "SELECT ocel_id, ocel_type, rowid FROM event ORDER BY rowid";
        let mut stmt = db.prepare(sql).map_err(syntax)?;
        let mut base = stmt.query([]).map_err(syntax)?;
        while let Some(b) = base.next().map_err(syntax)? {
            let (id, activity) = match both(b) {
                Ok(texts) => texts,
                Err(error) => {
                    self.loader.tolerate(error)?;
                    continue;
                }
            };
            let Some(&i) = by_name.get(activity) else {
                let detail = format!("event {id:?} has the undeclared type {activity:?}");
                self.loader.tolerate(syntax(detail))?;
                continue;
            };
            let t = &types[i];
            // Without its table, a type was reported before. Its events have
            // no time.
            let (Some(rows), Some(table)) = (&mut cursors[i], &t.table) else {
                self.loader.tolerate(no_time(id))?;
                continue;
            };
            let place = t.attributes.len() + 2;
            let position: i64 = b.get(2).map_err(syntax)?;
            // Rows before this position belong to events that were skipped.
            while at(rows.get(), place)?.is_some_and(|p| p < position) {
                rows.advance().map_err(syntax)?;
            }
            let mut added = false;
            let mut first = true;
            while at(rows.get(), place)? == Some(position) {
                if let (true, Some(r)) = (first, rows.get()) {
                    added = self.event(r, t, id)?;
                } else if added {
                    let detail = format!("another row for event {id:?} in {table:?}");
                    self.loader.issue(Issue::DuplicateId, || detail)?;
                }
                first = false;
                rows.advance().map_err(syntax)?;
            }
            if first {
                let detail = format!("event {id:?} has no row in {table:?}");
                self.loader.tolerate(syntax(detail))?;
            }
        }
        Ok(())
    }

    /// Reads an event from the row of its type's table. Returns `false` if it
    /// was skipped.
    fn event(&mut self, r: &Row<'_>, t: &Type, id: &str) -> Result<bool> {
        let activity = &t.name;
        let Ok(time) = text(r.get_ref(1).map_err(syntax)?) else {
            self.loader.tolerate(no_time(id))?;
            return Ok(false);
        };
        if !self.loader.add(Statement::Event { id, activity, time })? {
            return Ok(false);
        }
        self.cells(r, t, |name, value| Statement::EventValue {
            event: id,
            activity,
            name,
            value,
        })?;
        Ok(true)
    }

    /// Adds a statement for each non-empty attribute cell of a type table's
    /// row.
    fn cells<'s>(
        &mut self,
        r: &'s Row<'_>,
        t: &'s Type,
        statement: impl Fn(&'s str, Raw<'s>) -> Statement<'s>,
    ) -> Result {
        for (i, name) in t.attributes.iter().enumerate() {
            let value = match r.get_ref(i + 2).map_err(syntax)? {
                ValueRef::Null => continue,
                ValueRef::Integer(v) => Ok(Raw::Integer(v)),
                ValueRef::Real(v) => Ok(Raw::Float(v)),
                v @ ValueRef::Text(_) => text(v).map(Raw::Text),
                ValueRef::Blob(_) => Err(syntax(format!("{name:?}: a blob"))),
            };
            match value {
                Ok(value) => {
                    self.loader.add(statement(name, value))?;
                }
                Err(error) => self.loader.tolerate(error)?,
            }
        }
        Ok(())
    }

    /// Visits each edge in row order, preserving repeated occurrences.
    ///
    /// The caller supplies fixed schema identifiers, and `statement` makes one
    /// from the two ends and the qualifier. A NULL qualifier becomes `None`
    /// and an empty string remains `Some("")`.
    fn edges(
        &mut self,
        table: &'static str,
        from: &str,
        to: &str,
        statement: for<'s> fn(&'s str, &'s str, Option<&'s str>) -> Statement<'s>,
    ) -> Result {
        if self.missing.contains(&table) {
            return Ok(());
        }
        let sql = format!("SELECT {from}, {to}, ocel_qualifier FROM {table} ORDER BY rowid");
        let mut stmt = self.db.prepare(&sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        while let Some(row) = rows.next().map_err(syntax)? {
            let qualifier = match row.get_ref(2).map_err(syntax)? {
                ValueRef::Null => Ok(None),
                v => text(v).map(Some),
            };
            match (both(row), qualifier) {
                (Ok((a, b)), Ok(qualifier)) => {
                    self.loader.add(statement(a, b, qualifier))?;
                }
                (Err(error), _) | (_, Err(error)) => self.loader.tolerate(error)?,
            }
        }
        Ok(())
    }
}

/// The columns to select from a type table `t`: ID, time, attributes.
fn columns(t: &Type) -> String {
    let mut columns = String::from("t.ocel_id, ");
    columns += if t.timed { "t.ocel_time" } else { "NULL" };
    for name in &t.attributes {
        columns += ", t.";
        columns += &quote(name);
    }
    columns
}

/// The SQL condition that a row of a type table `t` is for a record of the
/// type `?1`. The key of the sorted table finds only text, whatever type the
/// column has.
fn is_record(base: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM sorted_{base} b \
         WHERE b.ocel_type = ?1 AND b.ocel_id = CAST(t.ocel_id AS TEXT))"
    )
}

/// The position in the last column of an event's row.
fn at(row: Option<&Row<'_>>, column: usize) -> Result<Option<i64>> {
    row.map(|r| r.get(column)).transpose().map_err(syntax)
}

/// The first two cells of a row, which have to be text.
fn both<'r>(row: &'r Row<'_>) -> Result<(&'r str, &'r str)> {
    let cell = |i| text(row.get_ref(i).map_err(syntax)?);
    Ok((cell(0)?, cell(1)?))
}

/// A record whose time cannot be read.
fn no_time(id: &str) -> ImportError {
    syntax(format!("{id:?}: ocel_time is not text"))
}

/// A text cell.
fn text(value: ValueRef<'_>) -> Result<&str> {
    match value {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes).map_err(syntax),
        _ => Err(syntax("a number or blob where text was expected")),
    }
}

/// Maps a declared SQL type to the name that OCEL 2.0 uses.
///
/// Match substrings in order, ignoring ASCII case. Boolean and temporal
/// declarations take precedence over integer, text and real affinities.
/// Unrecognized and missing declarations default to strings.
fn data_type(declared: &str) -> &'static str {
    let t = declared.to_ascii_uppercase();
    let has = |s: &str| t.contains(s);
    if has("BOOL") {
        "boolean"
    } else if has("DATE") || has("TIME") {
        "time"
    } else if has("INT") {
        "integer"
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        "string"
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        "float"
    } else {
        "string"
    }
}
