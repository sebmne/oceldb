//! Decode OCEL 2.0 JSON arrays into calls to the shared import rules.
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
//! The first pass reads declarations and streams records once both type
//! lists are known. Encountering a record array earlier triggers a second
//! pass over *all* record arrays. See [`super::Importer`] for the resulting
//! ordering constraint. Unknown top-level keys produce warnings. Unknown
//! keys inside an element are ignored.

use std::borrow::Cow;
use std::fmt;
use std::path::Path;

use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

use super::report::ImportError;
use super::rules::{Kind, Raw, Rules};
use crate::store::Mapped;

/// Reads the JSON file at `path` into `rules`. The file is mapped, not
/// loaded, so it may be larger than memory.
pub(super) fn read_file(path: &Path, rules: &mut Rules) -> Result<(), ImportError> {
    let bytes = Mapped::<u8>::open(path)?;
    read(bytes.as_slice(), rules)
}

/// Reads a log from JSON text into `rules`.
pub(super) fn read(bytes: &[u8], rules: &mut Rules) -> Result<(), ImportError> {
    let mut state = State {
        rules,
        second: false,
        types: [false; 2],
        deferred: false,
        error: None,
    };
    state.pass(bytes)?;
    if state.deferred {
        state.second = true;
        state.pass(bytes)?;
    }
    Ok(())
}

/// Tracks the shared declarations and diagnostics across JSON passes.
///
/// The input slice outlives each deserializer. Replaying a deferred array
/// avoids keeping unresolved records in memory until its types appear.
struct State<'r> {
    rules: &'r mut Rules,
    /// This is the second pass, for deferred records.
    second: bool,
    /// Whether `eventTypes` and `objectTypes` were read.
    types: [bool; 2],
    /// Records were skipped in the first pass.
    deferred: bool,
    /// Original rule failure retained across Serde's text error channel.
    error: Option<ImportError>,
}

impl State<'_> {
    /// Consumes one top-level object and rejects trailing non-whitespace.
    ///
    /// Restore the structured rule error, if any, before reporting a generic
    /// Serde parse error.
    fn pass(&mut self, bytes: &[u8]) -> Result<(), ImportError> {
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let result = de.deserialize_map(&mut *self).and_then(|()| de.end());
        match (self.error.take(), result) {
            (Some(error), _) => Err(error),
            (None, Err(error)) => Err(Rules::syntax(error.to_string())),
            (None, Ok(())) => Ok(()),
        }
    }

    /// Keeps a rule's error and turns it into a serde error.
    fn check<E: de::Error>(&mut self, result: Result<(), ImportError>) -> Result<(), E> {
        result.map_err(|error| {
            self.error = Some(error);
            E::custom("rejected")
        })
    }
}

impl<'de> Visitor<'de> for &mut State<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an OCEL 2.0 JSON object")
    }

    /// Routes arrays to their readers and reports unknown keys on the first pass.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            let list = match &*key {
                "eventTypes" => List::Types(Kind::Event),
                "objectTypes" => List::Types(Kind::Object),
                "events" => List::Events,
                "objects" => List::Objects,
                other => {
                    if !self.second {
                        let r = self.rules.unknown(&format!("top-level key {other:?}"));
                        self.check(r)?;
                    }
                    map.next_value::<IgnoredAny>()?;
                    continue;
                }
            };
            let read = match list {
                List::Types(kind) => {
                    self.types[kind as usize] = true;
                    !self.second
                }
                List::Events | List::Objects if self.second => true,
                List::Events | List::Objects => {
                    // The second pass reads all records, so do not start again.
                    let ready = self.types == [true; 2] && !self.deferred;
                    self.deferred |= !ready;
                    ready
                }
            };
            if read {
                map.next_value_seed(Elements {
                    state: &mut *self,
                    list,
                })?;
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
struct Elements<'s, 'r> {
    state: &'s mut State<'r>,
    list: List,
}

impl<'de> DeserializeSeed<'de> for Elements<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Elements<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list")
    }

    /// Converts one array element at a time so its temporary strings can be released.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let state = self.state;
        match self.list {
            List::Types(kind) => {
                while let Some(t) = seq.next_element::<JType>()? {
                    let r = declare(state.rules, kind, &t);
                    state.check(r)?;
                }
            }
            List::Events => {
                while let Some(e) = seq.next_element::<JEvent>()? {
                    let r = event(state.rules, &e);
                    state.check(r)?;
                }
            }
            List::Objects => {
                while let Some(o) = seq.next_element::<JObject>()? {
                    let r = object(state.rules, &o);
                    state.check(r)?;
                }
            }
        }
        Ok(())
    }
}

/// Registers a type before resolving its field declarations.
fn declare(rules: &mut Rules, kind: Kind, t: &JType<'_>) -> Result<(), ImportError> {
    rules.declare_type(kind, &t.name)?;
    for a in t.attributes.iter().flatten() {
        rules.declare_attribute(kind, &t.name, &a.name, &a.data_type)?;
    }
    Ok(())
}

/// Submits one event, its assignments and every link in source order.
fn event(rules: &mut Rules, e: &JEvent<'_>) -> Result<(), ImportError> {
    rules.event(&e.id, &e.activity, &e.time)?;
    for a in e.attributes.iter().flatten() {
        rules.event_value(&e.id, &e.activity, &a.name, a.value.raw())?;
    }
    for r in e.relationships.iter().flatten() {
        rules.link(&e.id, &r.object, r.qualifier.as_deref())?;
    }
    Ok(())
}

/// Submits one object, its history entries and outgoing relations.
fn object(rules: &mut Rules, o: &JObject<'_>) -> Result<(), ImportError> {
    rules.object(&o.id, &o.otype)?;
    for a in o.attributes.iter().flatten() {
        let time = a.time.as_deref();
        rules.object_value(&o.id, &o.otype, &a.name, time, a.value.raw())?;
    }
    for r in o.relationships.iter().flatten() {
        rules.relation(&o.id, &r.object, r.qualifier.as_deref())?;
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
/// own the decoded text until the reader submits the current record.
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
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Scalar;

        impl<'de> Visitor<'de> for Scalar {
            type Value = JRaw<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, number, boolean or null")
            }
            fn visit_borrowed_str<E>(self, s: &'de str) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Borrowed(s)))
            }
            fn visit_str<E>(self, s: &str) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Owned(s.to_owned())))
            }
            fn visit_string<E>(self, s: String) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Text(Cow::Owned(s)))
            }
            fn visit_i64<E>(self, i: i64) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Integer(i))
            }
            fn visit_u64<E>(self, u: u64) -> Result<JRaw<'de>, E> {
                Ok(i64::try_from(u).map_or(JRaw::Float(u as f64), JRaw::Integer))
            }
            fn visit_f64<E>(self, f: f64) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Float(f))
            }
            fn visit_bool<E>(self, b: bool) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Boolean(b))
            }
            fn visit_unit<E>(self) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Null)
            }
            fn visit_none<E>(self) -> Result<JRaw<'de>, E> {
                Ok(JRaw::Null)
            }
        }

        de.deserialize_any(Scalar)
    }
}
