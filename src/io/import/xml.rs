//! Translate OCEL 2.0 XML into statements.
//!
//! ```text
//! <log>
//!   <object-types><object-type name><attributes>
//!     <attribute name type/>                     a declaration
//!   </attributes></object-type></object-types>
//!   <event-types> same, with event-type </event-types>
//!   <objects><object id type>
//!     <attributes><attribute name time>value</attribute></attributes>
//!     <objects><relationship object-id qualifier/></objects>
//!   </object></objects>
//!   <events><event id type time>
//!     <attributes><attribute name>value</attribute></attributes>
//!     <objects><relationship object-id qualifier/></objects>
//!   </event></events>
//! </log>
//! ```
//!
//! In a relationship list the reader accepts `<relationship>`, `<object>` and
//! `<relobj>`, which published logs use. Unknown elements produce warnings and are skipped. Unknown
//! XML attributes are ignored. The sections can have any order, see
//! [`Sections`].

use std::borrow::Cow;

use quick_xml::Reader;
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::Event;

use crate::io::elements::{Element, Elements};
use crate::io::loader::Loader;
use crate::io::report::{ImportError, Issue, Result};
use crate::io::sections::Sections;
use crate::io::statement::{Kind, Raw, Since, Statement};

/// Reads a log from XML text.
pub(super) fn read(xml: &[u8], loader: &mut Loader) -> Result {
    let mut pass = Pass {
        reader: Reader::from_reader(xml),
        loader,
        sections: Sections::default(),
        in_section: false,
        text: String::new(),
    };
    pass.log()?;
    if pass.sections.start_second_pass() {
        pass.reader = Reader::from_reader(xml);
        pass.log()?;
    }
    Ok(())
}

/// One traversal of the text.
struct Pass<'a, 'l> {
    reader: Reader<&'a [u8]>,
    loader: &'l mut Loader,
    sections: Sections,
    /// Whether the reader is inside one of the children of `<log>`.
    in_section: bool,
    /// Holds an attribute's value.
    text: String,
}

impl<'a> Elements<'a> for Pass<'a, '_> {
    fn reader(&mut self) -> &mut Reader<&'a [u8]> {
        &mut self.reader
    }

    fn tolerate(&mut self, error: ImportError) -> Result {
        self.loader.tolerate(error)
    }

    fn stray_text(&mut self) -> Result {
        // Both passes come across what stands between the sections.
        if !self.in_section && !self.sections.report_unknown() {
            return Ok(());
        }
        let error = self.syntax("text where an element was expected");
        self.tolerate(error)
    }
}

impl<'a> Pass<'a, '_> {
    /// Reports and skips an element the format does not define.
    fn unknown(&mut self, element: &Element<'_>, within: &str) -> Result {
        if self.sections.report_unknown() {
            self.loader.issue(Issue::UnknownContent, || {
                let name = element.start.name();
                let name = String::from_utf8_lossy(name.as_ref());
                format!("element <{name}> in <{within}>")
            })?;
        }
        self.skip(element)
    }

    /// The text content of an element, into `self.text`. Returns `false` if
    /// it is not a text and should be skipped.
    fn text(&mut self, element: &Element<'_>) -> Result<bool> {
        self.text.clear();
        if element.empty {
            return Ok(true);
        }
        loop {
            let event = self.reader.read_event().map_err(|e| self.syntax(e))?;
            let part: Cow<'_, str> = match &event {
                Event::Text(t) => t.xml10_content().map_err(|e| self.syntax(e))?,
                Event::CData(t) => t.xml10_content().map_err(|e| self.syntax(e))?,
                Event::GeneralRef(r) => {
                    let resolved = match r.resolve_char_ref().map_err(|e| self.syntax(e))? {
                        Some(c) => Some(Cow::Owned(c.to_string())),
                        None => {
                            let name = r.decode().map_err(|e| self.syntax(e))?;
                            resolve_predefined_entity(&name).map(Cow::Borrowed)
                        }
                    };
                    resolved.ok_or_else(|| self.syntax("unknown entity"))?
                }
                Event::Comment(_) | Event::PI(_) => continue,
                Event::End(_) => return Ok(true),
                Event::Start(_) | Event::Empty(_) => {
                    let error = self.syntax("an element inside a value");
                    self.tolerate(error)?;
                    if let Event::Start(start) = event {
                        self.skip(&Element {
                            start,
                            empty: false,
                        })?;
                    }
                    self.skip(element)?;
                    return Ok(false);
                }
                _ => return Err(self.syntax("unexpected end of file")),
            };
            self.text.push_str(&part);
        }
    }

    fn log(&mut self) -> Result {
        let root = self.root()?;
        if root.start.name().as_ref() != b"log" {
            return Err(self.syntax("the root element is not <log>"));
        }
        self.children(&root, |p, section| {
            p.in_section = true;
            match section.start.name().as_ref() {
                b"event-types" => p.types(&section, Kind::Event),
                b"object-types" => p.types(&section, Kind::Object),
                b"events" => p.records(&section, "events", b"event", Self::event),
                b"objects" => p.records(&section, "objects", b"object", Self::object),
                _ => p.unknown(&section, "log"),
            }?;
            p.in_section = false;
            Ok(())
        })?;
        self.end()
    }

    /// Reads a section of records with `read`, which gets one `element`.
    fn records(
        &mut self,
        section: &Element<'a>,
        within: &str,
        element: &[u8],
        read: fn(&mut Self, &Element<'a>) -> Result,
    ) -> Result {
        if !self.sections.read_records() {
            return self.skip(section);
        }
        self.children(section, |p, record| {
            if record.start.name().as_ref() != element {
                return p.unknown(&record, within);
            }
            read(p, &record)
        })
    }

    /// Reads the declarations of one kind and their nested attribute types.
    fn types(&mut self, section: &Element<'a>, kind: Kind) -> Result {
        if !self.sections.read_types(kind) {
            return self.skip(section);
        }
        let element: &[u8] = match kind {
            Kind::Event => b"event-type",
            Kind::Object => b"object-type",
        };
        self.children(section, |p, t| {
            if t.start.name().as_ref() != element {
                return p.unknown(&t, "types");
            }
            let Some([name]) = p.required(&t, ["name"])? else {
                return Ok(());
            };
            p.loader.add(Statement::Type { kind, name: &name })?;
            p.children(&t, |p, attributes| {
                if attributes.start.name().as_ref() != b"attributes" {
                    return p.unknown(&attributes, "type");
                }
                p.children(&attributes, |p, a| {
                    if a.start.name().as_ref() != b"attribute" {
                        return p.unknown(&a, "attributes");
                    }
                    let Some([attribute, data_type]) = p.required(&a, ["name", "type"])? else {
                        return Ok(());
                    };
                    p.loader.add(Statement::Attribute {
                        kind,
                        owner: &name,
                        name: &attribute,
                        data_type: &data_type,
                    })?;
                    p.skip(&a)
                })
            })
        })
    }

    /// Reads an event, its assignments and its event–object relationships.
    fn event(&mut self, e: &Element<'a>) -> Result {
        let Some([id, activity, time]) = self.required(e, ["id", "type", "time"])? else {
            return Ok(());
        };
        let added = self.loader.add(Statement::Event {
            id: &id,
            activity: &activity,
            time: &time,
        })?;
        if !added {
            return self.skip(e);
        }
        self.children(e, |p, part| match part.start.name().as_ref() {
            b"attributes" => p.children(&part, |p, a| {
                if a.start.name().as_ref() != b"attribute" {
                    return p.unknown(&a, "attributes");
                }
                let Some([name]) = p.required(&a, ["name"])? else {
                    return Ok(());
                };
                if !p.text(&a)? {
                    return Ok(());
                }
                p.loader.add(Statement::EventValue {
                    event: &id,
                    activity: &activity,
                    name: &name,
                    value: Raw::Text(&p.text),
                })?;
                Ok(())
            }),
            b"objects" => p.relationships(&part, |loader, object, qualifier| {
                loader.add(Statement::Link {
                    event: &id,
                    object,
                    qualifier,
                })?;
                Ok(())
            }),
            _ => p.unknown(&part, "event"),
        })
    }

    /// Reads an object, its timestamped changes and its outgoing relations.
    fn object(&mut self, o: &Element<'a>) -> Result {
        let Some([id, otype]) = self.required(o, ["id", "type"])? else {
            return Ok(());
        };
        let added = self.loader.add(Statement::Object {
            id: &id,
            otype: &otype,
        })?;
        if !added {
            return self.skip(o);
        }
        self.children(o, |p, part| match part.start.name().as_ref() {
            b"attributes" => p.children(&part, |p, a| {
                if a.start.name().as_ref() != b"attribute" {
                    return p.unknown(&a, "attributes");
                }
                let Some([name]) = p.required(&a, ["name"])? else {
                    return Ok(());
                };
                let time = p.attribute(&a, "time")?;
                if !p.text(&a)? {
                    return Ok(());
                }
                p.loader.add(Statement::ObjectValue {
                    object: &id,
                    otype: &otype,
                    name: &name,
                    since: time.as_deref().map_or(Since::Missing, Since::Time),
                    value: Raw::Text(&p.text),
                })?;
                Ok(())
            }),
            b"objects" => p.relationships(&part, |loader, target, qualifier| {
                loader.add(Statement::Relation {
                    source: &id,
                    target,
                    qualifier,
                })?;
                Ok(())
            }),
            _ => p.unknown(&part, "object"),
        })
    }

    /// The `<objects>` of an event or object: its relationships. `add` gets
    /// the other end and the qualifier of each.
    fn relationships(
        &mut self,
        list: &Element<'a>,
        mut add: impl FnMut(&mut Loader, &str, Option<&str>) -> Result,
    ) -> Result {
        self.children(list, |p, r| {
            if !matches!(
                r.start.name().as_ref(),
                b"relationship" | b"object" | b"relobj"
            ) {
                return p.unknown(&r, "objects");
            }
            let Some([object]) = p.required(&r, ["object-id"])? else {
                return Ok(());
            };
            let qualifier = p.attribute(&r, "qualifier")?;
            add(p.loader, &object, qualifier.as_deref())?;
            p.skip(&r)
        })
    }
}
