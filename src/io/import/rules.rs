//! Convert exchange values and enforce the import policy shared by all readers.
//!
//! Each reader passes names, timestamps and [`Raw`] values to [`Rules`].
//! Send declarations before records so each attribute can be converted
//! according to its declared type. The same rules apply to timestamps and
//! initial assignments regardless of the input format.
//!
//! The builder handles checks that require the complete log, including
//! duplicate IDs, dangling references and repeated event values.

use std::collections::HashMap;
use std::mem;

use super::report::{ImportError, Issue, Report};
use crate::io::{data_type_of, time};
use crate::{DataType, EffectiveTime, OCELBuilder, Timestamp, Value};

/// An attribute value as a reader found it.
// Which variants a build uses depends on its format features.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Raw<'a> {
    Text(&'a str),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    /// No value (an empty SQLite column, a JSON `null`).
    Null,
}

type Result = std::result::Result<(), ImportError>;

/// The declared attributes of each event or object type.
#[derive(Default)]
struct Types(HashMap<String, HashMap<String, DataType>>);

impl Types {
    /// Resolves an attribute type within the namespace of one owner.
    fn get(&self, owner: &str, name: &str) -> Option<DataType> {
        self.0.get(owner)?.get(name).copied()
    }
}

/// Which kind of type a declaration is for.
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Event,
    Object,
}

impl Kind {
    /// Returns the declaration kind used in diagnostics.
    fn noun(self) -> &'static str {
        match self {
            Self::Event => "event type",
            Self::Object => "object type",
        }
    }
}

/// Converts format-specific scalars and applies record-level import policy.
///
/// Readers register declarations before assigning values. The builder
/// resolves references and detects duplicates across records later.
pub(crate) struct Rules {
    builder: OCELBuilder,
    events: Types,
    objects: Types,
    report: Report,
    /// Object values at the Unix epoch are initial values.
    epoch_is_initial: bool,
    /// Times without zone are UTC by the format's convention, so they
    /// are not warned about.
    zoneless_is_utc: bool,
    /// Holds a value converted to text.
    text: String,
}

impl Rules {
    /// Starts a fresh report and separate event and object declaration tables.
    pub(crate) fn new(builder: OCELBuilder, epoch_is_initial: bool) -> Self {
        Self {
            builder,
            events: Types::default(),
            objects: Types::default(),
            report: Report::default(),
            epoch_is_initial,
            zoneless_is_utc: false,
            text: String::new(),
        }
    }

    /// Declares that the format reads times without zone as UTC, as
    /// SQLite's date functions do.
    #[cfg(feature = "sqlite")]
    pub(crate) fn zoneless_times_are_utc(&mut self) {
        self.zoneless_is_utc = true;
    }

    /// Returns the pending builder and diagnostics collected before global checks.
    pub(crate) fn finish(self) -> (OCELBuilder, Report) {
        (self.builder, self.report)
    }

    /// Counts a warning or rejects, by the issue.
    pub(super) fn issue(&mut self, issue: Issue, detail: impl FnOnce() -> String) -> Result {
        if issue.rejects() {
            return Err(ImportError::rejected(issue, detail()));
        }
        self.report.warn(issue, detail);
        Ok(())
    }

    /// Moves the builder through one consuming operation and retains its new state.
    fn step(&mut self, f: impl FnOnce(OCELBuilder) -> OCELBuilder) {
        self.builder = f(mem::take(&mut self.builder));
    }

    /// Content the format does not define, such as an unknown key.
    pub(crate) fn unknown(&mut self, what: &str) -> Result {
        self.issue(Issue::UnknownContent, || what.to_owned())
    }

    /// Wraps a reader's diagnostic in a rejection with the common syntax code.
    pub(crate) fn syntax(detail: impl Into<String>) -> ImportError {
        ImportError::rejected(Issue::Syntax, detail)
    }

    /// Declares a type. A second declaration of one name is merged.
    pub(crate) fn declare_type(&mut self, kind: Kind, name: &str) -> Result {
        let types = match kind {
            Kind::Event => &mut self.events,
            Kind::Object => &mut self.objects,
        };
        if types.0.contains_key(name) {
            return self.issue(Issue::DuplicateDeclaration, || {
                format!("{} {name:?} declared twice", kind.noun())
            });
        }
        types.0.insert(name.to_owned(), HashMap::new());
        match kind {
            Kind::Event => self.step(|b| b.activity(name)),
            Kind::Object => self.step(|b| b.otype(name)),
        }
        Ok(())
    }

    /// Declares an attribute of a declared type. `data_type` is the
    /// format's name for it.
    pub(crate) fn declare_attribute(
        &mut self,
        kind: Kind,
        owner: &str,
        name: &str,
        data_type: &str,
    ) -> Result {
        let Some(t) = data_type_of(data_type) else {
            return self.issue(Issue::UnknownDataType, || {
                format!(
                    "{} {owner:?}, attribute {name:?}: {data_type:?}",
                    kind.noun()
                )
            });
        };
        let types = match kind {
            Kind::Event => &mut self.events,
            Kind::Object => &mut self.objects,
        };
        let attributes = types.0.entry(owner.to_owned()).or_default();
        if let Some(&old) = attributes.get(name) {
            let issue = if old == t {
                Issue::DuplicateDeclaration
            } else {
                Issue::ConflictingDeclaration
            };
            return self.issue(issue, || {
                format!(
                    "{} {owner:?}, attribute {name:?} declared twice",
                    kind.noun()
                )
            });
        }
        attributes.insert(name.to_owned(), t);
        match kind {
            Kind::Event => self.step(|b| b.event_field(owner, name, t)),
            Kind::Object => self.step(|b| b.object_field(owner, name, t)),
        }
        Ok(())
    }

    /// Declares a type that a record names but no declaration does.
    fn undeclared(&mut self, kind: Kind, name: &str) -> Result {
        let types = match kind {
            Kind::Event => &self.events,
            Kind::Object => &self.objects,
        };
        if types.0.contains_key(name) {
            return Ok(());
        }
        self.issue(Issue::UndeclaredType, || {
            format!("{} {name:?}", kind.noun())
        })?;
        self.declare_type(kind, name)
    }

    /// Resolves the activity and normalizes the event time before buffering the row.
    pub(crate) fn event(&mut self, id: &str, activity: &str, time: &str) -> Result {
        self.undeclared(Kind::Event, activity)?;
        let t = self.time(time, || format!("event {id:?}"))?;
        self.step(|b| b.event(id, activity, t));
        Ok(())
    }

    /// Registers an object, inferring an empty type declaration if necessary.
    pub(crate) fn object(&mut self, id: &str, otype: &str) -> Result {
        self.undeclared(Kind::Object, otype)?;
        self.step(|b| b.object(id, otype));
        Ok(())
    }

    /// A value of `event`, whose activity is `activity`.
    pub(crate) fn event_value(
        &mut self,
        event: &str,
        activity: &str,
        name: &str,
        value: Raw<'_>,
    ) -> Result {
        let Some(t) = self.events.get(activity, name) else {
            return self.issue(Issue::UndeclaredAttribute, || {
                format!("event {event:?}: {name:?} is not declared on {activity:?}")
            });
        };
        let mut text = mem::take(&mut self.text);
        let place = || format!("event {event:?}, attribute {name:?}");
        let result = match self.value(t, value, &mut text, place) {
            Ok(Some(v)) => {
                self.step(|b| b.event_value(event, name, v));
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        self.text = text;
        result
    }

    /// Adds an assignment after resolving its field on `otype`.
    ///
    /// A missing timestamp always denotes an initial value. An explicit
    /// Unix epoch follows the importer's configured policy.
    pub(crate) fn object_value(
        &mut self,
        object: &str,
        otype: &str,
        name: &str,
        time: Option<&str>,
        value: Raw<'_>,
    ) -> Result {
        let Some(t) = self.objects.get(otype, name) else {
            return self.issue(Issue::UndeclaredAttribute, || {
                format!("object {object:?}: {name:?} is not declared on {otype:?}")
            });
        };
        let place = || format!("object {object:?}, attribute {name:?}");
        let at = match time {
            None => EffectiveTime::Initial,
            Some(time) => match self.time(time, place)? {
                t if t.as_unix_micros() == 0 && self.epoch_is_initial => EffectiveTime::Initial,
                t => EffectiveTime::At(t),
            },
        };
        let mut text = mem::take(&mut self.text);
        let result = match self.value(t, value, &mut text, place) {
            Ok(Some(v)) => {
                self.step(|b| b.object_value(object, name, at, v));
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        self.text = text;
        result
    }

    /// Buffers one E2O occurrence for ID resolution during the build.
    pub(crate) fn link(&mut self, event: &str, object: &str, qualifier: Option<&str>) -> Result {
        self.step(|b| b.link(event, object, qualifier));
        Ok(())
    }

    /// Preserves the recorded direction while deferring both endpoint lookups.
    pub(crate) fn relation(
        &mut self,
        source: &str,
        target: &str,
        qualifier: Option<&str>,
    ) -> Result {
        self.step(|b| b.relation(source, target, qualifier));
        Ok(())
    }

    /// Parses a timestamp and uses `place` to identify the record in diagnostics.
    fn time(
        &mut self,
        text: &str,
        place: impl Fn() -> String,
    ) -> std::result::Result<Timestamp, ImportError> {
        let Some(p) = time::parse(text) else {
            return Err(ImportError::rejected(
                Issue::Time,
                format!("{}: {text:?}", place()),
            ));
        };
        if !p.zoned && !self.zoneless_is_utc {
            self.issue(Issue::LocalTime, || format!("{}: {text:?}", place()))?;
        }
        if p.truncated {
            self.issue(Issue::SubMicrosecond, || format!("{}: {text:?}", place()))?;
        }
        Ok(Timestamp::from_unix_micros(p.micros))
    }

    /// Converts a non-null input to the declared type. Null yields `None`.
    ///
    /// Converted strings borrow the caller's scratch buffer `text`.
    fn value<'a>(
        &mut self,
        t: DataType,
        raw: Raw<'a>,
        text: &'a mut String,
        place: impl Fn() -> String,
    ) -> std::result::Result<Option<Value<'a>>, ImportError> {
        use std::fmt::Write;
        let value = match (t, raw) {
            (_, Raw::Null) => return Ok(None),
            (DataType::String, Raw::Text(s)) => Some(Value::String(s)),
            (DataType::String, other) => {
                text.clear();
                // Writing to a String cannot fail.
                let _ = match other {
                    Raw::Integer(i) => write!(text, "{i}"),
                    Raw::Float(f) => write!(text, "{f}"),
                    Raw::Boolean(b) => write!(text, "{b}"),
                    Raw::Text(_) | Raw::Null => Ok(()),
                };
                Some(Value::String(text))
            }
            (DataType::Integer, Raw::Integer(i)) => Some(Value::Integer(i)),
            (DataType::Integer, Raw::Float(f)) => integral(f).map(Value::Integer),
            (DataType::Integer, Raw::Text(s)) => s.trim().parse().ok().map(Value::Integer),
            (DataType::Float, Raw::Float(f)) => Some(Value::Float(f)),
            (DataType::Float, Raw::Integer(i)) => Some(Value::Float(i as f64)),
            (DataType::Float, Raw::Text(s)) => s.trim().parse().ok().map(Value::Float),
            (DataType::Boolean, Raw::Boolean(b)) => Some(Value::Boolean(b)),
            (DataType::Boolean, Raw::Integer(i @ (0 | 1))) => Some(Value::Boolean(i == 1)),
            (DataType::Boolean, Raw::Text(s)) => boolean(s.trim()).map(Value::Boolean),
            (DataType::Time, Raw::Text(s)) => Some(Value::Time(self.time(s, &place)?)),
            _ => None,
        };
        match value {
            Some(v) => Ok(Some(v)),
            None => Err(ImportError::rejected(
                Issue::ValueType,
                format!("{}: {raw:?} is not {t:?}", place()),
            )),
        }
    }
}

/// A float that is an integer, such as `3.0`.
fn integral(f: f64) -> Option<i64> {
    // i64::MAX as f64 rounds up to 2^63, which is out of range.
    let in_range = (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f);
    (f.fract() == 0.0 && in_range).then_some(f as i64)
}

/// Accepts ASCII case variants of `true` and `false` and the digits `1` and `0`.
fn boolean(s: &str) -> Option<bool> {
    if s.eq_ignore_ascii_case("true") || s == "1" {
        Some(true)
    } else if s.eq_ignore_ascii_case("false") || s == "0" {
        Some(false)
    } else {
        None
    }
}
