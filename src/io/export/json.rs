//! Write OCEL 2.0 JSON with one element per line.
//!
//! Types follow declaration order, objects are grouped by type and events
//! are chronological. Each relationship list follows its stored order.
//! Integers, finite floats and booleans use native JSON values. Timestamps
//! and non-finite floats use strings interpreted by the reader according
//! to the field declaration.

use std::io::{self, Write};

use crate::io::data_type_name;
use crate::{Direction, EffectiveTime, Fields, OCEL, Timestamp, Value};

/// Streams the log in store order, including empty declarations and repeated edges.
pub(super) fn write(ocel: &OCEL, out: impl Write) -> io::Result<()> {
    let mut w = Writer { out };
    w.raw("{\n\"objectTypes\": [")?;
    let mut lines = Lines::default();
    for t in ocel.otypes() {
        lines.next(&mut w.out)?;
        w.declaration(t.name(), t.fields())?;
    }
    w.raw("\n],\n\"eventTypes\": [")?;
    let mut lines = Lines::default();
    for a in ocel.activities() {
        lines.next(&mut w.out)?;
        w.declaration(a.name(), a.fields())?;
    }
    w.raw("\n],\n\"objects\": [")?;
    let mut lines = Lines::default();
    for o in ocel.objects() {
        lines.next(&mut w.out)?;
        w.raw("{\"id\":")?;
        w.string(o.id())?;
        w.raw(",\"type\":")?;
        w.string(o.otype().name())?;
        w.raw(",\"attributes\":[")?;
        let mut first = true;
        for field in o.otype().fields() {
            // The field is the object's own, so the history exists.
            for (at, value) in o.history(field).into_iter().flatten() {
                w.comma(&mut first)?;
                w.raw("{\"name\":")?;
                w.string(field.name())?;
                w.raw(",\"time\":")?;
                let micros = match at {
                    EffectiveTime::Initial => 0,
                    EffectiveTime::At(t) => t.as_unix_micros(),
                };
                w.time(micros)?;
                w.raw(",\"value\":")?;
                w.value(value)?;
                w.raw("}")?;
            }
        }
        w.raw("],\"relationships\":[")?;
        let mut first = true;
        for r in o.relations(Direction::Outgoing) {
            w.comma(&mut first)?;
            w.relationship(r.target().id(), r.qualifier())?;
        }
        w.raw("]}")?;
    }
    w.raw("\n],\n\"events\": [")?;
    let mut lines = Lines::default();
    for e in ocel.events() {
        lines.next(&mut w.out)?;
        w.raw("{\"id\":")?;
        w.string(e.id())?;
        w.raw(",\"type\":")?;
        w.string(e.activity().name())?;
        w.raw(",\"time\":")?;
        w.time(e.time().as_unix_micros())?;
        w.raw(",\"attributes\":[")?;
        let mut first = true;
        for (field, value) in e.values() {
            w.comma(&mut first)?;
            w.raw("{\"name\":")?;
            w.string(field.name())?;
            w.raw(",\"value\":")?;
            w.value(value)?;
            w.raw("}")?;
        }
        w.raw("],\"relationships\":[")?;
        let mut first = true;
        for l in e.links() {
            w.comma(&mut first)?;
            w.relationship(l.object().id(), l.qualifier())?;
        }
        w.raw("]}")?;
    }
    w.raw("\n]\n}\n")?;
    w.out.flush()
}

/// Encodes individual JSON tokens directly into the caller's output stream.
struct Writer<W> {
    out: W,
}

impl<W: Write> Writer<W> {
    /// Writes trusted syntax verbatim. Escape record text before writing it.
    fn raw(&mut self, s: &str) -> io::Result<()> {
        self.out.write_all(s.as_bytes())
    }

    /// Writes a separator before every array entry except the first.
    fn comma(&mut self, first: &mut bool) -> io::Result<()> {
        if !std::mem::take(first) {
            self.raw(",")?;
        }
        Ok(())
    }

    /// Escapes a string and includes the surrounding JSON quotes.
    fn string(&mut self, s: &str) -> io::Result<()> {
        serde_json::to_writer(&mut self.out, s).map_err(io::Error::from)
    }

    /// Formats a signed count of microseconds as a UTC timestamp.
    fn time(&mut self, micros: i64) -> io::Result<()> {
        write!(self.out, "\"{}\"", Timestamp::from_unix_micros(micros))
    }

    /// Writes native JSON scalars where possible and quotes timestamps and non-finite floats.
    fn value(&mut self, value: Value<'_>) -> io::Result<()> {
        match value {
            Value::Integer(i) => write!(self.out, "{i}"),
            Value::Float(f) if f.is_finite() => {
                serde_json::to_writer(&mut self.out, &f).map_err(io::Error::from)
            }
            // JSON has no NaN or infinity; Rust parses these names back.
            Value::Float(f) => self.string(&f.to_string()),
            Value::Boolean(b) => write!(self.out, "{b}"),
            Value::String(s) => self.string(s),
            Value::Time(t) => self.time(t.as_unix_micros()),
        }
    }

    /// Writes one type and its fields in declaration order.
    fn declaration(&mut self, name: &str, fields: Fields<'_>) -> io::Result<()> {
        self.raw("{\"name\":")?;
        self.string(name)?;
        self.raw(",\"attributes\":[")?;
        let mut first = true;
        for f in fields {
            self.comma(&mut first)?;
            self.raw("{\"name\":")?;
            self.string(f.name())?;
            self.raw(",\"type\":")?;
            self.string(data_type_name(f.data_type()))?;
            self.raw("}")?;
        }
        self.raw("]}")
    }

    /// Writes one endpoint and omits the qualifier only when it is absent.
    fn relationship(&mut self, object: &str, qualifier: Option<&str>) -> io::Result<()> {
        self.raw("{\"objectId\":")?;
        self.string(object)?;
        if let Some(q) = qualifier {
            self.raw(",\"qualifier\":")?;
            self.string(q)?;
        }
        self.raw("}")
    }
}

/// Separates the elements of a list, one per line.
#[derive(Default)]
struct Lines {
    started: bool,
}

impl Lines {
    fn next(&mut self, out: &mut impl Write) -> io::Result<()> {
        let separator: &[u8] = if self.started { b",\n" } else { b"\n" };
        self.started = true;
        out.write_all(separator)
    }
}
