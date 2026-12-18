//! Write OCEL 2.0 XML with one record per line.
//!
//! Records follow the same order as in JSON. Each edge becomes a
//! `<relationship>` element. Values are text, including named NaN and
//! infinity values.
//!
//! XML 1.0 excludes most control characters, U+FFFE and U+FFFF. The
//! writer returns [`io::ErrorKind::InvalidData`] for these characters.
//! It escapes carriage returns everywhere, and tabs and line feeds in
//! attributes, to preserve whitespace through XML normalization.

use std::io::{self, Write};

use crate::io::data_type_name;
use crate::{Direction, EffectiveTime, Fields, OCEL, Timestamp, Value};

/// Streams the log in store order, including empty declarations and repeated edges.
pub(super) fn write(ocel: &OCEL, out: impl Write) -> io::Result<()> {
    let mut w = Writer { out };
    w.raw("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<log>\n<object-types>\n")?;
    for t in ocel.otypes() {
        w.declaration("object-type", t.name(), t.fields())?;
    }
    w.raw("</object-types>\n<event-types>\n")?;
    for a in ocel.activities() {
        w.declaration("event-type", a.name(), a.fields())?;
    }
    w.raw("</event-types>\n<objects>\n")?;
    for o in ocel.objects() {
        w.raw("<object id=\"")?;
        w.escaped(o.id(), true)?;
        w.raw("\" type=\"")?;
        w.escaped(o.otype().name(), true)?;
        w.raw("\"><attributes>")?;
        for field in o.otype().fields() {
            // The field is the object's own, so the history exists.
            for (at, value) in o.history(field).into_iter().flatten() {
                w.raw("<attribute name=\"")?;
                w.escaped(field.name(), true)?;
                w.raw("\" time=\"")?;
                let micros = match at {
                    EffectiveTime::Initial => 0,
                    EffectiveTime::At(t) => t.as_unix_micros(),
                };
                w.time(micros)?;
                w.raw("\">")?;
                w.value(value)?;
                w.raw("</attribute>")?;
            }
        }
        w.raw("</attributes><objects>")?;
        for r in o.relations(Direction::Outgoing) {
            w.relationship(r.target().id(), r.qualifier())?;
        }
        w.raw("</objects></object>\n")?;
    }
    w.raw("</objects>\n<events>\n")?;
    for e in ocel.events() {
        w.raw("<event id=\"")?;
        w.escaped(e.id(), true)?;
        w.raw("\" type=\"")?;
        w.escaped(e.activity().name(), true)?;
        w.raw("\" time=\"")?;
        w.time(e.time().as_unix_micros())?;
        w.raw("\"><attributes>")?;
        for (field, value) in e.values() {
            w.raw("<attribute name=\"")?;
            w.escaped(field.name(), true)?;
            w.raw("\">")?;
            w.value(value)?;
            w.raw("</attribute>")?;
        }
        w.raw("</attributes><objects>")?;
        for l in e.links() {
            w.relationship(l.object().id(), l.qualifier())?;
        }
        w.raw("</objects></event>\n")?;
    }
    w.raw("</events>\n</log>\n")?;
    w.out.flush()
}

/// Encodes individual XML tokens directly into the caller's output stream.
struct Writer<W> {
    out: W,
}

impl<W: Write> Writer<W> {
    /// Writes trusted syntax verbatim. Escape record text before writing it.
    fn raw(&mut self, s: &str) -> io::Result<()> {
        self.out.write_all(s.as_bytes())
    }

    /// Writes `s` escaped for text, or for a double-quoted XML attribute.
    fn escaped(&mut self, s: &str, attribute: bool) -> io::Result<()> {
        let mut rest = s;
        while let Some(i) = rest.find(|c| needs_escape(c, attribute)) {
            self.raw(&rest[..i])?;
            let c = rest[i..].chars().next().unwrap_or_default();
            match c {
                '&' => self.raw("&amp;")?,
                '<' => self.raw("&lt;")?,
                '>' => self.raw("&gt;")?,
                '"' => self.raw("&quot;")?,
                '\t' | '\n' | '\r' => write!(self.out, "&#x{:X};", u32::from(c))?,
                _ => {
                    let message = format!("{c:?} cannot be written in XML 1.0, in {s:?}");
                    return Err(io::Error::new(io::ErrorKind::InvalidData, message));
                }
            }
            rest = &rest[i + c.len_utf8()..];
        }
        self.raw(rest)
    }

    /// Formats a signed count of microseconds as a UTC timestamp.
    fn time(&mut self, micros: i64) -> io::Result<()> {
        write!(self.out, "{}", Timestamp::from_unix_micros(micros))
    }

    /// Formats an assignment as XML character data using the declared scalar representation.
    fn value(&mut self, value: Value<'_>) -> io::Result<()> {
        match value {
            Value::Integer(i) => write!(self.out, "{i}"),
            // Debug writes the shortest text that parses back exactly.
            Value::Float(f) => write!(self.out, "{f:?}"),
            Value::Boolean(b) => write!(self.out, "{b}"),
            Value::String(s) => self.escaped(s, false),
            Value::Time(t) => self.time(t.as_unix_micros()),
        }
    }

    /// Writes one type and its fields in declaration order.
    fn declaration(&mut self, element: &str, name: &str, fields: Fields<'_>) -> io::Result<()> {
        write!(self.out, "<{element} name=\"")?;
        self.escaped(name, true)?;
        self.raw("\"><attributes>")?;
        for f in fields {
            self.raw("<attribute name=\"")?;
            self.escaped(f.name(), true)?;
            write!(self.out, "\" type=\"{}\"/>", data_type_name(f.data_type()))?;
        }
        writeln!(self.out, "</attributes></{element}>")
    }

    /// Writes one endpoint and omits the qualifier only when it is absent.
    fn relationship(&mut self, object: &str, qualifier: Option<&str>) -> io::Result<()> {
        self.raw("<relationship object-id=\"")?;
        self.escaped(object, true)?;
        if let Some(q) = qualifier {
            self.raw("\" qualifier=\"")?;
            self.escaped(q, true)?;
        }
        self.raw("\"/>")
    }
}

/// Identifies markup, forbidden characters and whitespace subject to XML normalization.
fn needs_escape(c: char, attribute: bool) -> bool {
    match c {
        '&' | '<' | '>' | '\r' => true,
        '"' | '\t' | '\n' => attribute,
        '\u{0}'..='\u{1F}' | '\u{FFFE}' | '\u{FFFF}' => true,
        _ => false,
    }
}
