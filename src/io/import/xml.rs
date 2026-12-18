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
use quick_xml::events::{BytesStart, Event};

use super::report::ImportError;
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

type Result<T = ()> = std::result::Result<T, ImportError>;

/// An element: its start tag and whether it has content.
struct Element<'a> {
    start: BytesStart<'a>,
    empty: bool,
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

impl<'a> Pass<'a, '_> {
    /// Attaches the current byte position to a malformed element or value.
    fn syntax(&self, detail: impl std::fmt::Display) -> ImportError {
        let at = self.reader.buffer_position();
        Rules::syntax(format!("byte {at}: {detail}"))
    }

    /// The next event that matters: comments, processing instructions,
    /// the declaration and whitespace between elements are skipped.
    fn next(&mut self) -> Result<Event<'a>> {
        loop {
            let event = self.reader.read_event().map_err(|e| self.syntax(e))?;
            match &event {
                Event::Comment(_) | Event::PI(_) | Event::Decl(_) | Event::DocType(_) => {}
                Event::Text(t) if t.iter().all(u8::is_ascii_whitespace) => {}
                _ => return Ok(event),
            }
        }
    }

    /// The next child element, or `None` at the parent's end tag.
    fn child(&mut self) -> Result<Option<Element<'a>>> {
        match self.next()? {
            Event::Start(start) => Ok(Some(Element {
                start,
                empty: false,
            })),
            Event::Empty(start) => Ok(Some(Element { start, empty: true })),
            Event::End(_) => Ok(None),
            Event::Eof => Err(self.syntax("unexpected end of file")),
            _ => Err(self.syntax("text where an element was expected")),
        }
    }

    /// Calls `f` for each child of an element.
    fn children(
        &mut self,
        parent: &Element<'a>,
        mut f: impl FnMut(&mut Self, Element<'a>) -> Result,
    ) -> Result {
        if parent.empty {
            return Ok(());
        }
        while let Some(child) = self.child()? {
            f(self, child)?;
        }
        Ok(())
    }

    /// Skips an element's content.
    fn skip(&mut self, element: &Element<'_>) -> Result {
        if !element.empty {
            let end = element.start.to_end().into_owned();
            self.reader
                .read_to_end(end.name())
                .map_err(|e| self.syntax(e))?;
        }
        Ok(())
    }

    /// Reports and skips an element the format does not define.
    fn unknown(&mut self, element: &Element<'_>, within: &str) -> Result {
        if !self.second {
            let name = String::from_utf8_lossy(element.start.name().as_ref()).into_owned();
            self.rules
                .unknown(&format!("element <{name}> in <{within}>"))?;
        }
        self.skip(element)
    }

    /// An XML attribute's value, if it is there.
    fn attribute(&self, e: &Element<'_>, name: &str) -> Result<Option<String>> {
        let Some(a) = e
            .start
            .try_get_attribute(name)
            .map_err(|e| self.syntax(e))?
        else {
            return Ok(None);
        };
        let value = a
            .decode_and_unescape_value(self.reader.decoder())
            .map_err(|e| self.syntax(e))?;
        Ok(Some(value.into_owned()))
    }

    /// An XML attribute that must be there.
    fn required(&self, e: &Element<'_>, name: &str) -> Result<String> {
        self.attribute(e, name)?.ok_or_else(|| {
            let element = String::from_utf8_lossy(e.start.name().as_ref()).into_owned();
            self.syntax(format!("<{element}> without {name:?}"))
        })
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
        let root = match self.next()? {
            Event::Start(start) => Element {
                start,
                empty: false,
            },
            Event::Empty(start) => Element { start, empty: true },
            _ => return Err(self.syntax("no root element")),
        };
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
            let read = p.second || p.types == [true; 2];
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
        // Nothing may follow the root element.
        match self.next()? {
            Event::Eof => Ok(()),
            _ => Err(self.syntax("content after </log>")),
        }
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
