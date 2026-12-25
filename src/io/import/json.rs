//! Translate OCEL 2.0 JSON into statements.
//!
//! ```text
//! { "objectTypes": [{ "name", "attributes": [{ "name", "type" }] }],
//!   "eventTypes":  [ same ],
//!   "objects": [{ "id", "type", "attributes": [{ "name", "time", "value" }],
//!                 "relationships": [{ "objectId", "qualifier" }] }],
//!   "events":  [{ "id", "type", "time", "attributes": [{ "name", "value" }],
//!                 "relationships": [{ "objectId", "qualifier" }] }] }
//! ```
//!
//! Unknown top-level keys produce warnings. Unknown keys inside an element are
//! ignored. The lists can have any order, see [`Sections`].
//!
//! If invalid parts are skipped, each element of a list is first read as raw
//! text. So the reader knows where the element ends, even if it has a wrong
//! shape, and can go on with the next one.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::io::loader::Loader;
use crate::io::report::{ImportError, Issue, Result};
use crate::io::sections::Sections;
use crate::io::statement::{Kind, Raw, Since, Statement};

/// Reads a log from JSON text.
pub(super) fn read(json: &[u8], loader: &mut Loader) -> Result {
    let mut pass = Pass {
        loader,
        sections: Sections::default(),
        error: None,
    };
    pass.run(json)?;
    if pass.sections.start_second_pass() {
        pass.run(json)?;
    }
    Ok(())
}

/// One traversal of the text.
struct Pass<'l> {
    loader: &'l mut Loader,
    sections: Sections,
    /// Why the loader rejected a statement. Serde's errors hold only text.
    error: Option<ImportError>,
}

impl Pass<'_> {
    /// Reads the top-level object, after which nothing may follow.
    fn run(&mut self, json: &[u8]) -> Result {
        let mut de = serde_json::Deserializer::from_slice(json);
        let result = de.deserialize_map(&mut *self).and_then(|()| de.end());
        match (self.error.take(), result) {
            (Some(error), _) => Err(error),
            (None, result) => result.map_err(ImportError::syntax),
        }
    }

    /// Keeps the loader's error and turns it into a serde error.
    fn check<E: de::Error>(&mut self, result: Result) -> std::result::Result<(), E> {
        result.map_err(|error| {
            self.error = Some(error);
            E::custom("rejected")
        })
    }
}

impl<'de> Visitor<'de> for &mut Pass<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OCEL 2.0 JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            let list = match &*key {
                "eventTypes" => List::Types(Kind::Event),
                "objectTypes" => List::Types(Kind::Object),
                "events" => List::Events,
                "objects" => List::Objects,
                other => {
                    if self.sections.report_unknown() {
                        let what = || format!("top-level key {other:?}");
                        let result = self.loader.issue(Issue::UnknownContent, what);
                        self.check(result)?;
                    }
                    map.next_value::<IgnoredAny>()?;
                    continue;
                }
            };
            let read = match list {
                List::Types(kind) => self.sections.read_types(kind),
                List::Events | List::Objects => self.sections.read_records(),
            };
            if read {
                map.next_value_seed(Elements { pass: self, list })?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

/// Identifies which record grammar applies to the current top-level array.
#[derive(Clone, Copy)]
enum List {
    Types(Kind),
    Events,
    Objects,
}

/// One of the four top-level lists, read element by element.
struct Elements<'p, 'l> {
    pass: &'p mut Pass<'l>,
    list: List,
}

impl<'de> DeserializeSeed<'de> for Elements<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> std::result::Result<(), D::Error> {
        de.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Elements<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list")
    }

    /// Converts one array element at a time so its temporary strings can be released.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        let pass = self.pass;
        if pass.loader.skips_invalid() {
            let mut index = 0;
            while let Some(raw) = seq.next_element::<&RawValue>()? {
                let result = element(pass.loader, self.list, index, raw.get());
                pass.check(result)?;
                index += 1;
            }
            return Ok(());
        }
        match self.list {
            List::Types(kind) => {
                while let Some(t) = seq.next_element::<JType>()? {
                    let result = declare(pass.loader, kind, &t);
                    pass.check(result)?;
                }
            }
            List::Events => {
                while let Some(e) = seq.next_element::<JEvent>()? {
                    let result = event(pass.loader, &e);
                    pass.check(result)?;
                }
            }
            List::Objects => {
                while let Some(o) = seq.next_element::<JObject>()? {
                    let result = object(pass.loader, &o);
                    pass.check(result)?;
                }
            }
        }
        Ok(())
    }
}

/// Reads the element of `list` at `index` and skips what is invalid in it.
fn element(loader: &mut Loader, list: List, index: usize, json: &str) -> Result {
    let error = match read_element(loader, list, json) {
        Ok(result) => return result,
        Err(error) => error,
    };
    let place = match list {
        List::Types(Kind::Event) => format!("eventTypes[{index}]"),
        List::Types(Kind::Object) => format!("objectTypes[{index}]"),
        List::Events => format!("events[{index}]"),
        List::Objects => format!("objects[{index}]"),
    };
    // Perhaps only an attribute or relationship is invalid.
    let error = match valid_parts(loader, list, &place, json)? {
        None => error,
        Some(rest) => match read_element(loader, list, &rest) {
            Ok(result) => return result,
            Err(error) => error,
        },
    };
    loader.tolerate(invalid(&place, &error))
}

/// Passes an element to the loader, unless it has a wrong shape.
fn read_element(loader: &mut Loader, list: List, json: &str) -> serde_json::Result<Result> {
    Ok(match list {
        List::Types(kind) => declare(loader, kind, &serde_json::from_str(json)?),
        List::Events => event(loader, &serde_json::from_str(json)?),
        List::Objects => object(loader, &serde_json::from_str(json)?),
    })
}

/// Counts the attributes and relationships of an element that have a wrong
/// shape. Returns the element without them, or `None` if there are none.
fn valid_parts(loader: &mut Loader, list: List, place: &str, json: &str) -> Result<Option<String>> {
    let raw = |list| RawValue::from_string(list).map_err(ImportError::syntax);
    let Ok(mut members) = serde_json::from_str::<BTreeMap<String, &RawValue>>(json) else {
        return Ok(None);
    };
    let mut rest = Vec::new();
    for key in ["attributes", "relationships"] {
        let Some(member) = members.get(key) else {
            continue;
        };
        let parts = match serde_json::from_str::<Option<Vec<&RawValue>>>(member.get()) {
            Ok(parts) => parts.unwrap_or_default(),
            Err(error) => {
                loader.tolerate(invalid(&format!("{place}.{key}"), &error))?;
                rest.push((key, raw(String::from("[]"))?));
                continue;
            }
        };
        let mut valid = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let part = part.get();
            let result = match (key, list) {
                ("relationships", List::Types(_)) => Ok(()),
                ("relationships", _) => serde_json::from_str::<JRelationship>(part).map(drop),
                (_, List::Types(_)) => serde_json::from_str::<JDecl>(part).map(drop),
                _ => serde_json::from_str::<JValue>(part).map(drop),
            };
            match result {
                Ok(()) => valid.push(part),
                Err(error) => loader.tolerate(invalid(&format!("{place}.{key}[{i}]"), &error))?,
            }
        }
        if valid.len() < parts.len() {
            rest.push((key, raw(format!("[{}]", valid.join(",")))?));
        }
    }
    if rest.is_empty() {
        return Ok(None);
    }
    for (key, list) in &rest {
        members.insert(String::from(*key), list);
    }
    serde_json::to_string(&members)
        .map(Some)
        .map_err(ImportError::syntax)
}

/// The error of a part with a wrong shape. Serde counts lines and columns
/// from the start of the part, so `place` replaces them.
fn invalid(place: &str, error: &serde_json::Error) -> ImportError {
    let error = error.to_string();
    let cause = error.rsplit_once(" at line ").map_or(&*error, |(c, _)| c);
    ImportError::syntax(format!("{place}: {cause}"))
}

fn declare(loader: &mut Loader, kind: Kind, t: &JType<'_>) -> Result {
    loader.add(Statement::Type {
        kind,
        name: &t.name,
    })?;
    for a in t.attributes.iter().flatten() {
        loader.add(Statement::Attribute {
            kind,
            owner: &t.name,
            name: &a.name,
            data_type: &a.data_type,
        })?;
    }
    Ok(())
}

fn event(loader: &mut Loader, e: &JEvent<'_>) -> Result {
    let added = loader.add(Statement::Event {
        id: &e.id,
        activity: &e.activity,
        time: &e.time,
    })?;
    if !added {
        return Ok(());
    }
    for a in e.attributes.iter().flatten() {
        loader.add(Statement::EventValue {
            event: &e.id,
            activity: &e.activity,
            name: &a.name,
            value: a.value.raw(),
        })?;
    }
    for r in e.relationships.iter().flatten() {
        loader.add(Statement::Link {
            event: &e.id,
            object: &r.object,
            qualifier: r.qualifier.as_deref(),
        })?;
    }
    Ok(())
}

fn object(loader: &mut Loader, o: &JObject<'_>) -> Result {
    let added = loader.add(Statement::Object {
        id: &o.id,
        otype: &o.otype,
    })?;
    if !added {
        return Ok(());
    }
    for a in o.attributes.iter().flatten() {
        loader.add(Statement::ObjectValue {
            object: &o.id,
            otype: &o.otype,
            name: &a.name,
            since: a.time.as_deref().map_or(Since::Missing, Since::Time),
            value: a.value.raw(),
        })?;
    }
    for r in o.relationships.iter().flatten() {
        loader.add(Statement::Relation {
            source: &o.id,
            target: &r.object,
            qualifier: r.qualifier.as_deref(),
        })?;
    }
    Ok(())
}

/// The shared JSON representation of an activity or object type.
#[derive(Deserialize)]
struct JType<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    #[serde(borrow, default)]
    attributes: Option<Vec<JDecl<'a>>>,
}

/// A field name and its declared OCEL type, before validation.
#[derive(Deserialize)]
struct JDecl<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    #[serde(borrow, rename = "type")]
    data_type: Cow<'a, str>,
}

/// One event and its nested rows, borrowing unescaped strings from the input.
#[derive(Deserialize)]
struct JEvent<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(borrow, rename = "type")]
    activity: Cow<'a, str>,
    #[serde(borrow)]
    time: Cow<'a, str>,
    #[serde(borrow, default)]
    attributes: Option<Vec<JValue<'a>>>,
    #[serde(borrow, default)]
    relationships: Option<Vec<JRelationship<'a>>>,
}

/// One object together with its attribute changes and outgoing edges.
#[derive(Deserialize)]
struct JObject<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(borrow, rename = "type")]
    otype: Cow<'a, str>,
    #[serde(borrow, default)]
    attributes: Option<Vec<JValue<'a>>>,
    #[serde(borrow, default)]
    relationships: Option<Vec<JRelationship<'a>>>,
}

/// An assignment whose timestamp is interpreted only for object attributes.
#[derive(Deserialize)]
struct JValue<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    /// Only object values have a time.
    #[serde(borrow, default)]
    time: Option<Cow<'a, str>>,
    #[serde(borrow)]
    value: JRaw<'a>,
}

/// An endpoint reference with a possibly absent qualifier.
#[derive(Deserialize)]
struct JRelationship<'a> {
    #[serde(borrow, rename = "objectId")]
    object: Cow<'a, str>,
    #[serde(borrow, default)]
    qualifier: Option<Cow<'a, str>>,
}

/// A scalar that can borrow the input even when nested in a record.
///
/// Serde lends unescaped strings directly. Strings that need unescaping
/// own the decoded text until the reader has passed on the current record.
enum JRaw<'a> {
    Text(Cow<'a, str>),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Null,
}

impl JRaw<'_> {
    /// Preserves the scalar's JSON type until the declared field type is known.
    fn raw(&self) -> Raw<'_> {
        match self {
            Self::Text(s) => Raw::Text(s),
            Self::Integer(i) => Raw::Integer(*i),
            Self::Float(f) => Raw::Float(*f),
            Self::Boolean(b) => Raw::Boolean(*b),
            Self::Null => Raw::Null,
        }
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for JRaw<'a> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> std::result::Result<Self, D::Error> {
        struct Scalar;

        impl<'de> Visitor<'de> for Scalar {
            type Value = JRaw<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, number, boolean or null")
            }
            fn visit_borrowed_str<E>(self, s: &'de str) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Borrowed(s)))
            }
            fn visit_str<E>(self, s: &str) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Owned(s.to_owned())))
            }
            fn visit_string<E>(self, s: String) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Owned(s)))
            }
            fn visit_i64<E>(self, i: i64) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Integer(i))
            }
            fn visit_u64<E>(self, u: u64) -> std::result::Result<JRaw<'de>, E> {
                Ok(i64::try_from(u).map_or(JRaw::Float(u as f64), JRaw::Integer))
            }
            fn visit_f64<E>(self, f: f64) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Float(f))
            }
            fn visit_bool<E>(self, b: bool) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Boolean(b))
            }
            fn visit_unit<E>(self) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Null)
            }
            fn visit_none<E>(self) -> std::result::Result<JRaw<'de>, E> {
                Ok(JRaw::Null)
            }
        }

        de.deserialize_any(Scalar)
    }
}
