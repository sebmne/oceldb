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
//! Times without zone are UTC, as SQLite's date functions read them.
//!
//! Rows are read in `rowid` order, so the file's order breaks ties, as
//! in the other formats. Every table is read as a stream.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, Row};

use crate::io::loader::Loader;
use crate::io::report::{ImportError, Issue, Result};
use crate::io::sql_quote as quote;
use crate::io::statement::{Kind, Raw, Statement};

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

/// Reads a log from the SQLite database at `path`.
pub(super) fn read(path: &Path, loader: &mut Loader) -> Result {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let db = Connection::open_with_flags(path, flags).map_err(syntax)?;
    loader.zoneless_times_are_utc();
    let mut reader = Reader { db: &db, loader };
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
    table: String,
    attributes: Vec<String>,
}

/// Reads the tables of a read-only database row by row.
struct Reader<'a, 'l> {
    db: &'a Connection,
    loader: &'l mut Loader,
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
                return Err(syntax(format!("no table {table:?}")));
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
            maps.push(row.get::<_, String>(0).map_err(syntax)?);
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
        while let Some(row) = rows.next().map_err(syntax)? {
            let name: String = row.get(0).map_err(syntax)?;
            let table = format!("{prefix}{}", row.get::<_, String>(1).map_err(syntax)?);
            self.loader.add(Statement::Type { kind, name: &name })?;
            let sql = "SELECT name, type FROM pragma_table_info(?1) ORDER BY cid";
            let mut columns = self.db.prepare(sql).map_err(syntax)?;
            let mut cols = columns.query([&table]).map_err(syntax)?;
            let mut attributes = Vec::new();
            let mut found = false;
            while let Some(col) = cols.next().map_err(syntax)? {
                found = true;
                let column: String = col.get(0).map_err(syntax)?;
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
                return Err(syntax(format!("no table {table:?} for type {name:?}")));
            }
            types.push(Type {
                name,
                table,
                attributes,
            });
        }
        Ok(types)
    }

    /// The number of rows `sql` counts.
    fn count(&self, sql: &str, param: &str) -> Result<i64> {
        self.db
            .query_row(sql, [param], |row| row.get(0))
            .map_err(syntax)
    }

    /// Copies the IDs of the base table (`event` or `object`) into the
    /// temporary table `sorted_<base>`, which finds them by type and ID.
    ///
    /// The file may have no index on them. A log can have hundreds of types,
    /// and each one would read the whole base table. The copy does not change
    /// the file, and no type table can have its name.
    fn sort_ids(&self, base: &str) -> Result {
        let sql = format!(
            "CREATE TEMP TABLE sorted_{base} (ocel_type TEXT, ocel_id TEXT, position INTEGER, \
             PRIMARY KEY (ocel_type, ocel_id, position)) WITHOUT ROWID; \
             INSERT INTO sorted_{base} SELECT ocel_type, ocel_id, rowid FROM {base} \
             WHERE ocel_type IS NOT NULL AND ocel_id IS NOT NULL ORDER BY 1, 2, 3;"
        );
        self.db.execute_batch(&sql).map_err(syntax)
    }

    /// Fails if a type table has rows for IDs that are not records of
    /// its type in the base table. Needs [`Self::sort_ids`].
    fn check_rows(&self, base: &str, t: &Type) -> Result {
        let table = quote(&t.table);
        // The primary key finds only text, whatever type the column has.
        let extra = format!(
            "SELECT count(*) FROM {table} t WHERE NOT EXISTS \
             (SELECT 1 FROM sorted_{base} b \
             WHERE b.ocel_type = ?1 AND b.ocel_id = CAST(t.ocel_id AS TEXT))"
        );
        if self.count(&extra, &t.name)? > 0 {
            let detail = format!(
                "{table} has rows for IDs that are no {base} of type {:?}",
                t.name
            );
            return Err(syntax(detail));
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
            let id = text(row.get_ref(0).map_err(syntax)?)?;
            let otype = text(row.get_ref(1).map_err(syntax)?)?;
            self.loader.add(Statement::Object { id, otype })?;
        }
        self.sort_ids("object")?;
        // An object's values are all in its type's table, so reading the
        // tables one after another keeps their order. An object needs no
        // row: it may have no values.
        for t in types {
            self.check_rows("object", t)?;
            let sql = format!(
                "SELECT {} FROM {} t ORDER BY t.rowid",
                columns(t, "t"),
                quote(&t.table)
            );
            let mut stmt = self.db.prepare(&sql).map_err(syntax)?;
            let mut rows = stmt.query([]).map_err(syntax)?;
            while let Some(r) = rows.next().map_err(syntax)? {
                let (id, time) = id_and_time(r)?;
                cells(r, t, |name, value| {
                    self.loader.add(Statement::ObjectValue {
                        object: id,
                        otype: &t.name,
                        name,
                        time: Some(time),
                        value,
                    })
                })?;
            }
        }
        Ok(())
    }

    /// Events, in the order of the `event` table: a type's rows are read
    /// alongside, joined to it, so that the file's order of events breaks
    /// ties of time as in the other formats.
    fn events(&mut self, types: &[Type]) -> Result {
        let db = self.db;
        self.sort_ids("event")?;
        for t in types {
            self.check_rows("event", t)?;
        }
        let mut statements = Vec::new();
        for t in types {
            // SQLite keeps the order of tables around a CROSS JOIN, so it looks
            // up each row of the type in the sorted IDs and not the reverse.
            let sql = format!(
                "SELECT {} FROM {} t CROSS JOIN sorted_event b \
                 ON b.ocel_type = ?1 AND b.ocel_id = CAST(t.ocel_id AS TEXT) \
                 ORDER BY b.position",
                columns(t, "t"),
                quote(&t.table)
            );
            statements.push(db.prepare(&sql).map_err(syntax)?);
        }
        let mut cursors = Vec::new();
        for (stmt, t) in statements.iter_mut().zip(types) {
            cursors.push(stmt.query([&t.name]).map_err(syntax)?);
        }
        let by_name: HashMap<&str, usize> = types
            .iter()
            .enumerate()
            .map(|(i, t)| (t.name.as_str(), i))
            .collect();

        let sql = "SELECT ocel_id, ocel_type FROM event ORDER BY rowid";
        let mut stmt = db.prepare(sql).map_err(syntax)?;
        let mut base = stmt.query([]).map_err(syntax)?;
        while let Some(b) = base.next().map_err(syntax)? {
            let id = text(b.get_ref(0).map_err(syntax)?)?;
            let activity = text(b.get_ref(1).map_err(syntax)?)?;
            let Some(&i) = by_name.get(activity) else {
                return Err(syntax(format!(
                    "event {id:?} has the undeclared type {activity:?}"
                )));
            };
            let t = &types[i];
            let row = cursors[i].next().map_err(syntax)?;
            let row = row.filter(|r| r.get_ref(0).ok().and_then(|v| text(v).ok()) == Some(id));
            let Some(r) = row else {
                let table = quote(&t.table);
                return Err(syntax(format!("event {id:?} has no row in {table}")));
            };
            let (_, time) = id_and_time(r)?;
            self.loader.add(Statement::Event { id, activity, time })?;
            cells(r, t, |name, value| {
                self.loader.add(Statement::EventValue {
                    event: id,
                    activity,
                    name,
                    value,
                })
            })?;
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
        table: &str,
        from: &str,
        to: &str,
        statement: for<'s> fn(&'s str, &'s str, Option<&'s str>) -> Statement<'s>,
    ) -> Result {
        let sql = format!("SELECT {from}, {to}, ocel_qualifier FROM {table} ORDER BY rowid");
        let mut stmt = self.db.prepare(&sql).map_err(syntax)?;
        let mut rows = stmt.query([]).map_err(syntax)?;
        while let Some(row) = rows.next().map_err(syntax)? {
            let a = text(row.get_ref(0).map_err(syntax)?)?;
            let b = text(row.get_ref(1).map_err(syntax)?)?;
            let q = match row.get_ref(2).map_err(syntax)? {
                ValueRef::Null => None,
                v => Some(text(v)?),
            };
            self.loader.add(statement(a, b, q))?;
        }
        Ok(())
    }
}

/// The columns of a type table to select, named through `table`: ID,
/// time, attributes.
fn columns(t: &Type, table: &str) -> String {
    let names = ["ocel_id", "ocel_time"].into_iter();
    let names = names.chain(t.attributes.iter().map(String::as_str));
    let columns: Vec<_> = names.map(|c| format!("{table}.{}", quote(c))).collect();
    columns.join(", ")
}

/// The ID and time of a type table's row.
fn id_and_time<'r>(r: &'r Row<'_>) -> Result<(&'r str, &'r str)> {
    let id = text(r.get_ref(0).map_err(syntax)?)?;
    match r.get_ref(1).map_err(syntax)? {
        time @ ValueRef::Text(_) => Ok((id, text(time)?)),
        _ => Err(syntax(format!("{id:?}: ocel_time is not text"))),
    }
}

/// Calls `f` for each non-empty attribute cell of a type table's row.
fn cells(r: &Row<'_>, t: &Type, mut f: impl FnMut(&str, Raw<'_>) -> Result) -> Result {
    for (i, name) in t.attributes.iter().enumerate() {
        let value = match r.get_ref(i + 2).map_err(syntax)? {
            ValueRef::Null => continue,
            ValueRef::Integer(v) => Raw::Integer(v),
            ValueRef::Real(v) => Raw::Float(v),
            v @ ValueRef::Text(_) => Raw::Text(text(v)?),
            ValueRef::Blob(_) => return Err(syntax(format!("{name:?}: a blob"))),
        };
        f(name, value)?;
    }
    Ok(())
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
