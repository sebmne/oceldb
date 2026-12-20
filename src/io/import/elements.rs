//! Walk through XML element by element, for every format written in XML.

use quick_xml::Reader;
use quick_xml::events::{BytesStart, Event};

use super::report::ImportError;
use super::rules::Rules;

pub(super) type Result<T = ()> = std::result::Result<T, ImportError>;

/// An element: its start tag and whether it has content.
pub(super) struct Element<'a> {
    pub(super) start: BytesStart<'a>,
    pub(super) empty: bool,
}

/// Steps through the elements of a mapped XML document.
pub(super) trait Elements<'a>: Sized {
    fn reader(&mut self) -> &mut Reader<&'a [u8]>;

    /// The root element, up to its content.
    fn root(&mut self) -> Result<Element<'a>> {
        match self.next()? {
            Event::Start(start) => Ok(Element {
                start,
                empty: false,
            }),
            Event::Empty(start) => Ok(Element { start, empty: true }),
            _ => Err(self.syntax("no root element")),
        }
    }

    /// Nothing may follow the root element.
    fn end(&mut self) -> Result {
        match self.next()? {
            Event::Eof => Ok(()),
            _ => Err(self.syntax("content after </log>")),
        }
    }

    /// Attaches the current byte position to a malformed element or value.
    fn syntax(&mut self, detail: impl std::fmt::Display) -> ImportError {
        let at = self.reader().buffer_position();
        Rules::syntax(format!("byte {at}: {detail}"))
    }

    /// The next event that matters: comments, processing instructions,
    /// the declaration and whitespace between elements are skipped.
    fn next(&mut self) -> Result<Event<'a>> {
        loop {
            let event = self.reader().read_event().map_err(|e| self.syntax(e))?;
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
            self.reader()
                .read_to_end(end.name())
                .map_err(|e| self.syntax(e))?;
        }
        Ok(())
    }

    /// An XML attribute's value, if it is there.
    fn attribute(&mut self, e: &Element<'_>, name: &str) -> Result<Option<String>> {
        let Some(a) = e
            .start
            .try_get_attribute(name)
            .map_err(|e| self.syntax(e))?
        else {
            return Ok(None);
        };
        let value = a
            .decode_and_unescape_value(self.reader().decoder())
            .map_err(|e| self.syntax(e))?;
        Ok(Some(value.into_owned()))
    }

    /// An XML attribute that must be there.
    fn required(&mut self, e: &Element<'_>, name: &str) -> Result<String> {
        self.attribute(e, name)?.ok_or_else(|| {
            let element = String::from_utf8_lossy(e.start.name().as_ref()).into_owned();
            self.syntax(format!("<{element}> without {name:?}"))
        })
    }
}
