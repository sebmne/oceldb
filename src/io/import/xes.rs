//! Translate a case-centric XES log into statements about an object-centric one.
//!
//! ```text
//! <log>
//!   <extension/> <global/> <classifier/>         descriptions, ignored
//!   <string key value/>                          an attribute of the log
//!   <trace>
//!     <string key value/> <int key value/> ...   attributes of the case
//!     <event> attributes </event>
//!   </trace>
//!   <event> attributes </event>                  an event without a case
//! </log>
//! ```
//!
//! Cases, resources, roles and groups become objects, see the section on XES
//! in `docs/api.md`. XES declares no attributes, so a first pass collects
//! them with their types, and a second one reads the records.

use std::collections::HashMap;

use quick_xml::Reader;

use crate::DataType;
use crate::io::elements::{Element, Elements};
use crate::io::loader::Loader;
use crate::io::report::{ImportError, Issue, Result};
use crate::io::statement::{Kind, Raw, Since, Statement};

const NAME: &str = "concept:name";
const TIME: &str = "time:timestamp";
/// The event attributes that name an object, and the object's type.
const ORGANIZATION: [(&str, &str); 3] = [
    ("org:resource", "resource"),
    ("org:role", "role"),
    ("org:group", "group"),
];
/// How deep attributes can be nested. Their names grow with every level.
const MAX_DEPTH: usize = 16;

/// Reads a log from XES text, with cases as objects of type `case_type`.
pub(super) fn read(xes: &[u8], case_type: &str, loader: &mut Loader) -> Result {
    let mut scan = Pass::new(xes, Scan::new(loader));
    scan.log()?;
    let (cases, objects) = scan.sink.declare(case_type)?;
    let load = Load {
        loader,
        case_type,
        cases,
        objects,
        events: HashMap::new(),
    };
    Pass::new(xes, load).log()
}

/// An attribute of a case or event.
struct Attribute {
    /// The keys from the outermost attribute to this one, joined by `/`.
    name: String,
    data_type: DataType,
    value: String,
}

/// What a pass does with the content of the log.
trait Sink {
    /// The attributes of the trace with this number, from 0. The first call
    /// has none and adds the case. The attributes can come in several parts,
    /// after the events as well.
    fn case(&mut self, trace: usize, attributes: &[Attribute]) -> Result;

    /// An event, with the number of its trace unless it is outside of one.
    fn event(&mut self, trace: Option<usize>, event: &Recorded<'_>) -> Result;

    /// Content without a place in OCEL.
    fn unsupported(&mut self, what: &str) -> Result;

    /// An element that XES does not define.
    fn unknown(&mut self, what: &str) -> Result;

    /// An invalid part. If this returns `Ok`, it is skipped.
    fn invalid(&mut self, error: ImportError) -> Result;
}

/// An event with the attributes that have a meaning in OCEL picked out.
struct Recorded<'a> {
    activity: &'a str,
    time: &'a str,
    /// The resource, role and group.
    organization: [Option<&'a str>; 3],
    attributes: Vec<&'a Attribute>,
}

/// One traversal of the text.
struct Pass<'a, S> {
    reader: Reader<&'a [u8]>,
    sink: S,
    /// How many traces began so far.
    traces: usize,
}

impl<'a, S: Sink> Elements<'a> for Pass<'a, S> {
    fn reader(&mut self) -> &mut Reader<&'a [u8]> {
        &mut self.reader
    }

    fn tolerate(&mut self, error: ImportError) -> Result {
        self.sink.invalid(error)
    }
}

impl<'a, S: Sink> Pass<'a, S> {
    fn new(bytes: &'a [u8], sink: S) -> Self {
        Self {
            reader: Reader::from_reader(bytes),
            sink,
            traces: 0,
        }
    }

    fn log(&mut self) -> Result {
        let root = self.root()?;
        if root.start.local_name().as_ref() != b"log" {
            return Err(self.syntax("the root element is not <log>"));
        }
        self.children(&root, |p, e| match e.start.local_name().as_ref() {
            b"trace" => p.trace(&e),
            b"event" => p.event(&e, None),
            b"extension" | b"global" | b"classifier" => p.skip(&e),
            _ => {
                let mut attributes = Vec::new();
                p.attribute_tree(&e, "log", &mut attributes)?;
                for attribute in attributes {
                    let what = format!("log attribute {:?}", attribute.name);
                    p.sink.unsupported(&what)?;
                }
                Ok(())
            }
        })?;
        self.end()
    }

    fn trace(&mut self, trace: &Element<'a>) -> Result {
        let number = self.traces;
        self.traces += 1;
        // Even a trace without attributes is a case.
        self.sink.case(number, &[])?;
        let mut attributes = Vec::new();
        self.children(trace, |p, e| {
            if e.start.local_name().as_ref() == b"event" {
                return p.event(&e, Some(number));
            }
            attributes.clear();
            p.attribute_tree(&e, "trace", &mut attributes)?;
            // An ignored element leaves nothing, and the case was added above.
            if attributes.is_empty() {
                return Ok(());
            }
            p.sink.case(number, &attributes)
        })
    }

    fn event(&mut self, event: &Element<'a>, trace: Option<usize>) -> Result {
        let mut attributes = Vec::new();
        self.children(event, |p, e| p.attribute_tree(&e, "event", &mut attributes))?;
        let (mut name, mut time, mut organization) = (None, None, [None; 3]);
        let mut others = Vec::with_capacity(attributes.len());
        for attribute in &attributes {
            let org = ORGANIZATION.iter().position(|o| o.0 == attribute.name);
            let place = match (attribute.name.as_str(), org) {
                (NAME, _) => &mut name,
                (TIME, _) => &mut time,
                (_, Some(i)) => &mut organization[i],
                _ => {
                    others.push(attribute);
                    continue;
                }
            };
            if place.is_some() {
                let at = self.reader.buffer_position();
                let detail = format!("byte {at}: event with two values for {:?}", attribute.name);
                let error = ImportError::rejected(Issue::DuplicateEventValue, detail);
                self.sink.invalid(error)?;
                continue;
            }
            *place = Some(attribute.value.as_str());
        }
        let Some(activity) = name else {
            let error = self.syntax(format!("event without {NAME:?}, its activity"));
            return self.tolerate(error);
        };
        let Some(time) = time else {
            let error = self.syntax(format!("event without {TIME:?}"));
            return self.tolerate(error);
        };
        let event = Recorded {
            activity,
            time,
            // An empty name is what exporters write for nobody.
            organization: organization.map(|name| name.filter(|name| !name.is_empty())),
            attributes: others,
        };
        self.sink.event(trace, &event)
    }

    /// Adds an attribute and the ones nested in it.
    fn attribute_tree(
        &mut self,
        element: &Element<'a>,
        within: &str,
        attributes: &mut Vec<Attribute>,
    ) -> Result {
        // The names of the attributes around the current element. A loop, as
        // the nesting of the file must not decide how deep calls go.
        let mut around: Vec<String> = Vec::new();
        let mut nested;
        let mut element = element;
        loop {
            if let Some(name) = self.one_attribute(element, within, &around, attributes)? {
                around.push(name);
            }
            loop {
                if around.is_empty() {
                    return Ok(());
                }
                match self.child()? {
                    Some(child) => {
                        nested = child;
                        element = &nested;
                        break;
                    }
                    None => {
                        around.pop();
                    }
                }
            }
        }
    }

    /// Adds one attribute. Returns its name if others can be nested in it,
    /// and has skipped its content otherwise.
    fn one_attribute(
        &mut self,
        element: &Element<'a>,
        within: &str,
        around: &[String],
        attributes: &mut Vec<Attribute>,
    ) -> Result<Option<String>> {
        let data_type = match element.start.local_name().as_ref() {
            b"string" | b"id" => Some(DataType::String),
            b"date" => Some(DataType::Time),
            b"int" => Some(DataType::Integer),
            b"float" => Some(DataType::Float),
            b"boolean" => Some(DataType::Boolean),
            // Holds only other attributes.
            b"container" | b"list" => None,
            other => {
                let other = String::from_utf8_lossy(other);
                let what = format!("element <{other}> in <{within}>");
                self.sink.unknown(&what)?;
                self.skip(element)?;
                return Ok(None);
            }
        };
        let Some([key]) = self.required(element, ["key"])? else {
            return Ok(None);
        };
        let name = match around.last() {
            Some(outer) => format!("{outer}/{key}"),
            None => key,
        };
        if element.start.local_name().as_ref() == b"list" || around.len() == MAX_DEPTH {
            let what = format!("list or deeply nested attribute {name:?} in <{within}>");
            self.sink.unsupported(&what)?;
            self.skip(element)?;
            return Ok(None);
        }
        if let Some(data_type) = data_type {
            let Some([value]) = self.required(element, ["value"])? else {
                return Ok(None);
            };
            attributes.push(Attribute {
                name: name.clone(),
                data_type,
                value,
            });
        }
        Ok((!element.empty).then_some(name))
    }
}

/// The first pass: collects declarations and the IDs of the cases.
struct Scan<'l> {
    loader: &'l mut Loader,
    activities: Ordered<Ordered<Declared>>,
    case: Ordered<Declared>,
    /// Which of [`ORGANIZATION`] occur.
    organization: [bool; 3],
    /// The name of each case.
    names: Vec<Option<String>>,
}

/// The type of an attribute.
struct Declared {
    data_type: DataType,
    /// Values have different types.
    mixed: bool,
}

impl<'l> Scan<'l> {
    fn new(loader: &'l mut Loader) -> Self {
        Self {
            loader,
            activities: Ordered::default(),
            case: Ordered::default(),
            organization: [false; 3],
            names: Vec::new(),
        }
    }

    /// Declares every type and attribute. Returns the IDs of the cases and
    /// the place for the other objects.
    fn declare(self, case_type: &str) -> Result<(Vec<String>, Objects)> {
        let loader = self.loader;
        for (activity, attributes) in &self.activities.all {
            declare_type(loader, Kind::Event, activity)?;
            declare_attributes(loader, Kind::Event, activity, attributes)?;
        }
        if !self.names.is_empty() {
            declare_type(loader, Kind::Object, case_type)?;
            declare_attributes(loader, Kind::Object, case_type, &self.case)?;
        }
        for ((_, otype), occurs) in ORGANIZATION.iter().zip(self.organization) {
            if occurs {
                declare_type(loader, Kind::Object, otype)?;
                declare_attribute(loader, Kind::Object, otype, NAME, DataType::String)?;
            }
        }
        let mut objects = Objects::default();
        let mut cases = Vec::with_capacity(self.names.len());
        for (i, name) in self.names.into_iter().enumerate() {
            cases.push(match name {
                Some(name) => objects.unique(loader, name)?,
                None => {
                    let id = objects.unique(loader, format!("{case_type}:{}", i + 1))?;
                    loader.issue(Issue::GeneratedId, || {
                        format!("case without a name: {id:?}")
                    })?;
                    id
                }
            });
        }
        Ok((cases, objects))
    }
}

fn declare_type(loader: &mut Loader, kind: Kind, name: &str) -> Result {
    loader.add(Statement::Type { kind, name })?;
    Ok(())
}

fn declare_attribute(
    loader: &mut Loader,
    kind: Kind,
    owner: &str,
    name: &str,
    data_type: DataType,
) -> Result {
    loader.add(Statement::Attribute {
        kind,
        owner,
        name,
        data_type: data_type.name(),
    })?;
    Ok(())
}

fn declare_attributes(
    loader: &mut Loader,
    kind: Kind,
    owner: &str,
    attributes: &Ordered<Declared>,
) -> Result {
    for (name, declared) in &attributes.all {
        let data_type = declared.data_type;
        declare_attribute(loader, kind, owner, name, data_type)?;
        if declared.mixed {
            loader.issue(Issue::MixedType, || {
                format!("attribute {name:?} of {owner:?}, read as {data_type}")
            })?;
        }
    }
    Ok(())
}

/// Adds an attribute, with a type that fits all its values so far.
fn declare(attributes: &mut Ordered<Declared>, attribute: &Attribute) {
    use DataType::{Float, Integer, String};
    let new = attribute.data_type;
    let declared = attributes.entry(&attribute.name, || Declared {
        data_type: new,
        mixed: false,
    });
    if declared.data_type != new {
        declared.mixed = true;
        declared.data_type = match (declared.data_type, new) {
            (Integer, Float) | (Float, Integer) => Float,
            _ => String,
        };
    }
}

impl Sink for Scan<'_> {
    fn case(&mut self, trace: usize, attributes: &[Attribute]) -> Result {
        if trace == self.names.len() {
            self.names.push(None);
        }
        for attribute in attributes {
            if attribute.name == NAME && !attribute.value.is_empty() {
                self.names[trace].get_or_insert_with(|| attribute.value.clone());
            }
            declare(&mut self.case, attribute);
        }
        Ok(())
    }

    fn event(&mut self, _: Option<usize>, event: &Recorded<'_>) -> Result {
        let declared = self.activities.entry(event.activity, Ordered::default);
        for attribute in &event.attributes {
            declare(declared, attribute);
        }
        for (occurs, name) in self.organization.iter_mut().zip(event.organization) {
            *occurs |= name.is_some();
        }
        Ok(())
    }

    fn unsupported(&mut self, what: &str) -> Result {
        self.loader
            .issue(Issue::UnsupportedContent, || what.to_owned())
    }

    fn unknown(&mut self, what: &str) -> Result {
        self.loader.issue(Issue::UnknownContent, || what.to_owned())
    }

    fn invalid(&mut self, error: ImportError) -> Result {
        self.loader.tolerate(error)
    }
}

/// The second pass: hands over the records.
struct Load<'l> {
    loader: &'l mut Loader,
    case_type: &'l str,
    /// The ID of each case.
    cases: Vec<String>,
    objects: Objects,
    /// How many events of each activity were read.
    events: HashMap<String, usize>,
}

impl Sink for Load<'_> {
    fn case(&mut self, trace: usize, attributes: &[Attribute]) -> Result {
        let id = &self.cases[trace];
        if attributes.is_empty() {
            self.loader.add(Statement::Object {
                id,
                otype: self.case_type,
            })?;
        }
        for attribute in attributes {
            self.loader.add(Statement::ObjectValue {
                object: id,
                otype: self.case_type,
                name: &attribute.name,
                since: Since::Beginning,
                value: Raw::Text(&attribute.value),
            })?;
        }
        Ok(())
    }

    fn event(&mut self, trace: Option<usize>, event: &Recorded<'_>) -> Result {
        let activity = event.activity;
        let number = match self.events.get_mut(activity) {
            Some(number) => {
                *number += 1;
                *number
            }
            None => {
                self.events.insert(activity.to_owned(), 1);
                1
            }
        };
        // Unique, as the number is all that follows the last underscore.
        let id = format!("{activity}_{number}");
        let added = self.loader.add(Statement::Event {
            id: &id,
            activity,
            time: event.time,
        })?;
        if !added {
            return Ok(());
        }
        for attribute in &event.attributes {
            self.loader.add(Statement::EventValue {
                event: &id,
                activity,
                name: &attribute.name,
                value: Raw::Text(&attribute.value),
            })?;
        }
        if let Some(trace) = trace {
            self.loader.add(Statement::Link {
                event: &id,
                object: &self.cases[trace],
                qualifier: Some(self.case_type),
            })?;
        }
        for (i, name) in event.organization.into_iter().enumerate() {
            if let Some(name) = name {
                let object = self.objects.named(self.loader, i, name)?;
                self.loader.add(Statement::Link {
                    event: &id,
                    object,
                    qualifier: Some(ORGANIZATION[i].1),
                })?;
            }
        }
        Ok(())
    }

    // The first pass has reported all of these.
    fn unsupported(&mut self, _: &str) -> Result {
        Ok(())
    }

    fn unknown(&mut self, _: &str) -> Result {
        Ok(())
    }

    fn invalid(&mut self, _: ImportError) -> Result {
        Ok(())
    }
}

/// The IDs of all objects.
#[derive(Default)]
struct Objects {
    /// Every ID in use, and how often it was asked for.
    taken: HashMap<String, usize>,
    /// Per entry of [`ORGANIZATION`], the ID for each name.
    named: [HashMap<String, String>; 3],
}

impl Objects {
    /// This ID, or if it is taken the first free one of `id#2`, `id#3`, ...
    fn unique(&mut self, loader: &mut Loader, id: String) -> Result<String> {
        let Some(mut count) = self.taken.get(&id).copied() else {
            self.taken.insert(id.clone(), 1);
            return Ok(id);
        };
        let other = loop {
            count += 1;
            let other = format!("{id}#{count}");
            if !self.taken.contains_key(&other) {
                break other;
            }
        };
        loader.issue(Issue::GeneratedId, || {
            format!("{id:?} is taken, so another object is {other:?}")
        })?;
        self.taken.insert(id, count);
        self.taken.insert(other.clone(), 1);
        Ok(other)
    }

    /// The ID of a resource, role or group, which is created at first sight.
    fn named(&mut self, loader: &mut Loader, i: usize, name: &str) -> Result<&str> {
        if !self.named[i].contains_key(name) {
            let otype = ORGANIZATION[i].1;
            let id = self.unique(loader, format!("{otype}:{name}"))?;
            loader.add(Statement::Object { id: &id, otype })?;
            loader.add(Statement::ObjectValue {
                object: &id,
                otype,
                name: NAME,
                since: Since::Beginning,
                value: Raw::Text(name),
            })?;
            self.named[i].insert(name.to_owned(), id);
        }
        Ok(&self.named[i][name])
    }
}

/// Values by name, in the order in which the names first occur.
struct Ordered<V> {
    all: Vec<(String, V)>,
    /// The position of each name in `all`.
    index: HashMap<String, usize>,
}

impl<V> Default for Ordered<V> {
    fn default() -> Self {
        Self {
            all: Vec::new(),
            index: HashMap::new(),
        }
    }
}

impl<V> Ordered<V> {
    /// The value for this name, added if there is none yet.
    fn entry(&mut self, name: &str, new: impl FnOnce() -> V) -> &mut V {
        let i = match self.index.get(name) {
            Some(&i) => i,
            None => {
                self.index.insert(name.to_owned(), self.all.len());
                self.all.push((name.to_owned(), new()));
                self.all.len() - 1
            }
        };
        &mut self.all[i].1
    }
}
