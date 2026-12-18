//! Write OCEL 2.0 SQLite tables in the log's iteration order.
//!
//! Each type maps to a unique table suffix made of ASCII letters, digits
//! and underscores. The declared column types `TEXT`, `INTEGER`, `REAL`,
//! `BOOLEAN` and `TIMESTAMP` let the reader recover field declarations.
//!
//! For each object, the first initial assignment of each field shares a
//! single row at the Unix epoch with an empty `ocel_changed_field`. Each
//! remaining assignment gets its own row naming the changed column.
//!
//! Relationship tables omit primary keys to preserve repeated occurrences
//! and absent qualifiers (`NULL`). NaN is written as the text `NaN` because
//! SQLite stores a floating-point NaN as `NULL`. Negative zero loses its
//! sign. Times are RFC 3339 text in UTC.

use std::collections::HashSet;
use std::path::Path;

use rusqlite::types::Value as Sql;
use rusqlite::{Connection, Statement, params_from_iter};

use crate::io::sql_quote as quote;
use crate::{DataType, Direction, EffectiveTime, Fields, OCEL, Timestamp, Value};

/// Keeps the database error as the source of the export I/O error.
fn io_error(error: rusqlite::Error) -> std::io::Error {
    std::io::Error::other(error)
}

/// Creates the SQLite representation in the exporter's staging file.
pub(super) fn write(ocel: &OCEL, path: &Path) -> std::io::Result<()> {
    write_db(ocel, path).map_err(io_error)
}

/// Populates the schema before the exporter publishes the file.
///
/// The destination is disposable until the transaction completes. The
/// writer disables journaling here only because failed exports discard
/// the entire staging file.
fn write_db(ocel: &OCEL, path: &Path) -> rusqlite::Result<()> {
    let mut db = Connection::open(path)?;
    db.execute_batch(
        "PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
         CREATE TABLE event_map_type (ocel_type TEXT PRIMARY KEY, ocel_type_map TEXT);
         CREATE TABLE object_map_type (ocel_type TEXT PRIMARY KEY, ocel_type_map TEXT);
         CREATE TABLE event (ocel_id TEXT PRIMARY KEY, ocel_type TEXT);
         CREATE TABLE object (ocel_id TEXT PRIMARY KEY, ocel_type TEXT);
         CREATE TABLE event_object (ocel_event_id TEXT, ocel_object_id TEXT, ocel_qualifier TEXT);
         CREATE TABLE object_object (ocel_source_id TEXT, ocel_target_id TEXT, ocel_qualifier TEXT);",
    )?;
    let tx = db.transaction()?;
    let mut maps = Maps::new();

    // Types and their tables.
    let mut object_tables = Vec::new();
    for t in ocel.otypes() {
        let map = maps.name(t.name());
        tx.execute(
            "INSERT INTO object_map_type VALUES (?1, ?2)",
            [t.name(), &map],
        )?;
        let table = format!("object_{map}");
        create(&tx, &table, t.fields(), true)?;
        object_tables.push(table);
    }
    let mut event_tables = Vec::new();
    for a in ocel.activities() {
        let map = maps.name(a.name());
        tx.execute(
            "INSERT INTO event_map_type VALUES (?1, ?2)",
            [a.name(), &map],
        )?;
        let table = format!("event_{map}");
        create(&tx, &table, a.fields(), false)?;
        event_tables.push(table);
    }

    // Objects, their values and relations.
    {
        let mut object = tx.prepare("INSERT INTO object VALUES (?1, ?2)")?;
        let mut relation = tx.prepare("INSERT INTO object_object VALUES (?1, ?2, ?3)")?;
        let mut inserts: Vec<Statement<'_>> = Vec::new();
        for (t, table) in ocel.otypes().zip(&object_tables) {
            let n = t.fields().len();
            let marks = vec!["?"; n + 3].join(", ");
            inserts.push(tx.prepare(&format!("INSERT INTO {} VALUES ({marks})", quote(table)))?);
        }
        let otypes: Vec<_> = ocel.otypes().map(|t| t.name()).collect();
        let mut cells: Vec<Sql> = Vec::new();
        for o in ocel.objects() {
            object.execute([o.id(), o.otype().name()])?;
            for r in o.relations(Direction::Outgoing) {
                relation.execute((o.id(), r.target().id(), r.qualifier()))?;
            }
            let t = o.otype();
            let insert = otypes
                .iter()
                .position(|&n| n == t.name())
                .and_then(|i| inserts.get_mut(i));
            let Some(insert) = insert else { continue };
            let fields: Vec<_> = t.fields().collect();
            // The first initial value of each field, in one row.
            let mut initial = vec![Sql::Null; fields.len()];
            let mut rest = Vec::new();
            for (i, &field) in fields.iter().enumerate() {
                let mut history = o.history(field).into_iter().flatten().peekable();
                if let Some(&(EffectiveTime::Initial, v)) = history.peek() {
                    initial[i] = sql(v);
                    history.next();
                }
                rest.extend(history.map(|(at, v)| (i, at, v)));
            }
            if initial.iter().any(|c| *c != Sql::Null) {
                cells.clear();
                cells.push(Sql::Text(o.id().to_owned()));
                cells.push(Sql::Text(time(0)));
                cells.extend(initial);
                cells.push(Sql::Null);
                insert.execute(params_from_iter(cells.iter()))?;
            }
            for (i, at, v) in rest {
                let micros = match at {
                    EffectiveTime::Initial => 0,
                    EffectiveTime::At(t) => t.as_unix_micros(),
                };
                cells.clear();
                cells.push(Sql::Text(o.id().to_owned()));
                cells.push(Sql::Text(time(micros)));
                cells.extend((0..fields.len()).map(|j| if j == i { sql(v) } else { Sql::Null }));
                cells.push(Sql::Text(fields[i].name().to_owned()));
                insert.execute(params_from_iter(cells.iter()))?;
            }
        }
    }

    // Events, their values and links.
    {
        let mut event = tx.prepare("INSERT INTO event VALUES (?1, ?2)")?;
        let mut link = tx.prepare("INSERT INTO event_object VALUES (?1, ?2, ?3)")?;
        let mut inserts: Vec<Statement<'_>> = Vec::new();
        for (a, table) in ocel.activities().zip(&event_tables) {
            let marks = vec!["?"; a.fields().len() + 2].join(", ");
            inserts.push(tx.prepare(&format!("INSERT INTO {} VALUES ({marks})", quote(table)))?);
        }
        let activities: Vec<_> = ocel.activities().map(|a| a.name()).collect();
        let mut cells: Vec<Sql> = Vec::new();
        for e in ocel.events() {
            let a = e.activity();
            event.execute([e.id(), a.name()])?;
            for l in e.links() {
                link.execute((e.id(), l.object().id(), l.qualifier()))?;
            }
            let insert = activities
                .iter()
                .position(|&n| n == a.name())
                .and_then(|i| inserts.get_mut(i));
            let Some(insert) = insert else { continue };
            cells.clear();
            cells.push(Sql::Text(e.id().to_owned()));
            cells.push(Sql::Text(time(e.time().as_unix_micros())));
            for field in a.fields() {
                let value = e.value(field).ok().flatten();
                cells.push(value.map_or(Sql::Null, sql));
            }
            insert.execute(params_from_iter(cells.iter()))?;
        }
    }
    tx.commit()?;
    db.close().map_err(|(_, e)| e)
}

/// Creates a type's table.
fn create(db: &Connection, table: &str, fields: Fields<'_>, object: bool) -> rusqlite::Result<()> {
    let mut columns = vec!["ocel_id TEXT".to_owned(), "ocel_time TIMESTAMP".to_owned()];
    if !object {
        columns[0].push_str(" PRIMARY KEY");
    }
    for f in fields {
        let t = match f.data_type() {
            DataType::String => "TEXT",
            DataType::Integer => "INTEGER",
            DataType::Float => "REAL",
            DataType::Boolean => "BOOLEAN",
            DataType::Time => "TIMESTAMP",
        };
        columns.push(format!("{} {t}", quote(f.name())));
    }
    if object {
        columns.push("ocel_changed_field TEXT".to_owned());
    }
    db.execute_batch(&format!(
        "CREATE TABLE {} ({})",
        quote(table),
        columns.join(", ")
    ))
}

/// Formats a timestamp as UTC text for the OCEL time columns.
fn time(micros: i64) -> String {
    Timestamp::from_unix_micros(micros).to_string()
}

/// Encodes one scalar, using text for NaN so SQLite cannot turn it into NULL.
fn sql(value: Value<'_>) -> Sql {
    match value {
        Value::Integer(i) => Sql::Integer(i),
        // SQLite stores NaN as NULL; text survives.
        Value::Float(f) if f.is_nan() => Sql::Text("NaN".to_owned()),
        Value::Float(f) => Sql::Real(f),
        Value::Boolean(b) => Sql::Integer(i64::from(b)),
        Value::String(s) => Sql::Text(s.to_owned()),
        Value::Time(t) => Sql::Text(time(t.as_unix_micros())),
    }
}

/// Unique table names for types.
struct Maps(HashSet<String>);

impl Maps {
    /// Names that would make a type's table one of the fixed tables:
    /// `event_object`, `object_object`, `event_map_type`, ….
    fn new() -> Self {
        Self(["object", "map_type"].map(str::to_owned).into())
    }

    /// Allocates a unique table suffix even when different type names normalize alike.
    fn name(&mut self, type_name: &str) -> String {
        let mut base: String = type_name
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if base.is_empty() {
            base.push_str("type");
        }
        let mut name = base.clone();
        let mut n = 1;
        while !self.0.insert(name.to_ascii_lowercase()) {
            n += 1;
            name = format!("{base}_{n}");
        }
        name
    }
}
