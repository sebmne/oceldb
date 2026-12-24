//! Decode OCEL 2.0 XML sections into calls to the shared import rules.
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
//! In a relationship list the reader accepts both `<relationship>` and
//! `<object>`. Unknown elements produce warnings and are skipped. Unknown
//! XML attributes are ignored.
//!
//! A record section encountered before both type lists are known triggers
//! a second pass over all record sections. See [`super::Importer`] for the
//! resulting ordering constraint.

use std::borrow::Cow;
use std::path::Path;

use quick_xml::Reader;
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::Event;

use super::elements::{Element, Elements, Result};
use super::rules::{Kind, Raw, Rules};
use crate::store::Mapped;

/// Reads the XML file at `path` into `rules`. The file is mapped, not
/// loaded, so it may be larger than memory.
pub(super) fn read_file(path: &Path, rules: &mut Rules) -> Result {
    let bytes = Mapped::<u8>::open(path)?;
    read(bytes.as_slice(), rules)
}

/// Reads a log from XML text into `rules`.
pub(super) fn read(bytes: &[u8], rules: &mut Rules) -> Result {
    let mut pass = Pass {
        reader: Reader::from_reader(bytes),
        rules,
        second: false,
        types: [false; 2],
        deferred: false,
        text: String::new(),
    };
    pass.log()?;
    if pass.deferred {
        pass.reader = Reader::from_reader(bytes);
        pass.second = true;
        pass.log()?;
    }
    Ok(())
}

/// One traversal of the mapped XML document.
///
/// A second traversal can reuse declarations and parse records deferred
/// by the first. The text buffer is reused between attributes.
struct Pass<'a, 'r> {
    reader: Reader<&'a [u8]>,
    rules: &'r mut Rules,
    /// This is the second pass, for deferred records.
    second: bool,
    /// Whether `event-types` and `object-types` were read.
    types: [bool; 2],
    /// Records were skipped in the first pass.
    deferred: bool,
    /// Holds an attribute's value.
    text: String,
}

impl<'a> Elements<'a> for Pass<'a, '_> {
    fn reader(&mut self) -> &mut Reader<&'a [u8]> {
        &mut self.reader
    }
}

impl<'a> Pass<'a, '_> {
    /// Reports and skips an element the format does not define.
    fn unknown(&mut self, element: &Element<'_>, within: &str) -> Result {
        if !self.second {
            let name = String::from_utf8_lossy(element.start.name().as_ref()).into_owned();
            self.rules
                .unknown(&format!("element <{name}> in <{within}>"))?;
        }
        self.skip(element)
    }

    /// The text content of an element, into `self.text`.
    fn text(&mut self, element: &Element<'_>) -> Result {
        self.text.clear();
        if element.empty {
            return Ok(());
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
                Event::End(_) => return Ok(()),
                _ => return Err(self.syntax("an element inside a value")),
            };
            self.text.push_str(&part);
        }
    }

    /// Reads the root sections and defers records whose declarations are pending.
    fn log(&mut self) -> Result {
        let root = self.root()?;
        if root.start.name().as_ref() != b"log" {
            return Err(self.syntax("the root element is not <log>"));
        }
        self.children(&root, |p, section| {
            let kind = match section.start.name().as_ref() {
                b"event-types" => Some(Kind::Event),
                b"object-types" => Some(Kind::Object),
                b"events" | b"objects" => None,
                _ => return p.unknown(&section, "log"),
            };
            if let Some(kind) = kind {
                p.types[kind as usize] = true;
                return if p.second {
                    p.skip(&section)
                } else {
                    p.types_section(&section, kind)
                };
            }
            // The second pass reads all records, so do not start again.
            let read = p.second || (p.types == [true; 2] && !p.deferred);
            p.deferred |= !p.second && !read;
            if !read {
                return p.skip(&section);
            }
            if section.start.name().as_ref() == b"events" {
                p.children(&section, |p, e| match e.start.name().as_ref() {
                    b"event" => p.event(&e),
                    _ => p.unknown(&e, "events"),
                })
            } else {
                p.children(&section, |p, o| match o.start.name().as_ref() {
                    b"object" => p.object(&o),
                    _ => p.unknown(&o, "objects"),
                })
            }
        })?;
        self.end()
    }

    /// Reads the declarations of one kind and their nested attribute types.
    fn types_section(&mut self, section: &Element<'a>, kind: Kind) -> Result {
        let element: &[u8] = match kind {
            Kind::Event => b"event-type",
            Kind::Object => b"object-type",
        };
        self.children(section, |p, t| {
            if t.start.name().as_ref() != element {
                return p.unknown(&t, "types");
            }
            let name = p.required(&t, "name")?;
            p.rules.declare_type(kind, &name)?;
            p.children(&t, |p, attributes| {
                if attributes.start.name().as_ref() != b"attributes" {
                    return p.unknown(&attributes, "type");
                }
                p.children(&attributes, |p, a| {
                    if a.start.name().as_ref() != b"attribute" {
                        return p.unknown(&a, "attributes");
                    }
                    let attribute = p.required(&a, "name")?;
                    let data_type = p.required(&a, "type")?;
                    p.rules
                        .declare_attribute(kind, &name, &attribute, &data_type)?;
                    p.skip(&a)
                })
            })
        })
    }

    /// Reads an event, its assignments and its event–object relationships.
    fn event(&mut self, e: &Element<'a>) -> Result {
        let id = self.required(e, "id")?;
        let activity = self.required(e, "type")?;
        let time = self.required(e, "time")?;
        self.rules.event(&id, &activity, &time)?;
        self.children(e, |p, part| match part.start.name().as_ref() {
            b"attributes" => p.children(&part, |p, a| {
                if a.start.name().as_ref() != b"attribute" {
                    return p.unknown(&a, "attributes");
                }
                let name = p.required(&a, "name")?;
                p.text(&a)?;
                p.rules
                    .event_value(&id, &activity, &name, Raw::Text(&p.text))
            }),
            b"objects" => p.relationships(&part, |rules, object, qualifier| {
                rules.link(&id, object, qualifier)
            }),
            _ => p.unknown(&part, "event"),
        })
    }

    /// Reads an object, its timestamped changes and its outgoing relations.
    fn object(&mut self, o: &Element<'a>) -> Result {
        let id = self.required(o, "id")?;
        let otype = self.required(o, "type")?;
        self.rules.object(&id, &otype)?;
        self.children(o, |p, part| match part.start.name().as_ref() {
            b"attributes" => p.children(&part, |p, a| {
                if a.start.name().as_ref() != b"attribute" {
                    return p.unknown(&a, "attributes");
                }
                let name = p.required(&a, "name")?;
                let time = p.attribute(&a, "time")?;
                p.text(&a)?;
                let value = Raw::Text(&p.text);
                p.rules
                    .object_value(&id, &otype, &name, time.as_deref(), value)
            }),
            b"objects" => p.relationships(&part, |rules, target, qualifier| {
                rules.relation(&id, target, qualifier)
            }),
            _ => p.unknown(&part, "object"),
        })
    }

    /// The `<objects>` of an event or object: its relationships.
    fn relationships(
        &mut self,
        list: &Element<'a>,
        mut f: impl FnMut(&mut Rules, &str, Option<&str>) -> Result,
    ) -> Result {
        self.children(list, |p, r| {
            if !matches!(r.start.name().as_ref(), b"relationship" | b"object") {
                return p.unknown(&r, "objects");
            }
            let object = p.required(&r, "object-id")?;
            let qualifier = p.attribute(&r, "qualifier")?;
            f(p.rules, &object, qualifier.as_deref())?;
            p.skip(&r)
        })
    }
}
