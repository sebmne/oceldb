//! Check the [`Statement`]s of a file and build the log from them.
//!
//! This is the only place that knows the rules of an import, so they are the
//! same for every format. `docs/api.md` lists them.
//!
//! The loader checks what one statement and the declarations before it show.
//! The builder checks what takes the complete log, such as duplicate IDs and
//! dangling references. Both end up in one [`Report`].

use std::collections::HashMap;
use std::path::Path;

use super::report::{ImportError, Issue, Report, Result};
use super::statement::{Kind, Raw, Statement};
use super::time;
use crate::builder::Findings;
use crate::{DataType, EffectiveTime, OCEL, OCELBuilder, Timestamp, Value};

/// Turns statements into a log.
pub(super) struct Loader {
    /// Only missing while one of its methods runs.
    builder: Option<OCELBuilder>,
    report: Report,
    event_types: Types,
    object_types: Types,
    /// Object values at the Unix epoch are initial values.
    epoch_is_initial: bool,
    /// Times without zone are UTC by the format's convention, so they
    /// are not warned about.
    zoneless_is_utc: bool,
}

/// The declared types of one kind, each with its attributes.
type Types = HashMap<String, HashMap<String, DataType>>;

impl Loader {
    pub(super) fn new(builder: OCELBuilder, epoch_is_initial: bool) -> Self {
        Self {
            builder: Some(builder),
            report: Report::default(),
            event_types: Types::default(),
            object_types: Types::default(),
            epoch_is_initial,
            zoneless_is_utc: false,
        }
    }

    /// Declares that the format reads times without zone as UTC, as
    /// SQLite's date functions do.
    #[cfg(feature = "sqlite")]
    pub(super) fn zoneless_times_are_utc(&mut self) {
        self.zoneless_is_utc = true;
    }

    /// Checks a statement and adds it to the log.
    pub(super) fn add(&mut self, statement: Statement<'_>) -> Result {
        match statement {
            Statement::Type { kind, name } => self.declare_type(kind, name),
            Statement::Attribute {
                kind,
                owner,
                name,
                data_type,
            } => self.declare_attribute(kind, owner, name, data_type),
            Statement::Event { id, activity, time } => {
                self.require_type(Kind::Event, activity)?;
                let time = self.time(time, || format!("event {id:?}"))?;
                self.build(|b| b.event(id, activity, time));
                Ok(())
            }
            Statement::Object { id, otype } => {
                self.require_type(Kind::Object, otype)?;
                self.build(|b| b.object(id, otype));
                Ok(())
            }
            Statement::EventValue {
                event,
                activity,
                name,
                value,
            } => self.event_value(event, activity, name, value),
            Statement::ObjectValue {
                object,
                otype,
                name,
                time,
                value,
            } => self.object_value(object, otype, name, time, value),
            Statement::Link {
                event,
                object,
                qualifier,
            } => {
                self.build(|b| b.link(event, object, qualifier));
                Ok(())
            }
            Statement::Relation {
                source,
                target,
                qualifier,
            } => {
                self.build(|b| b.relation(source, target, qualifier));
                Ok(())
            }
        }
    }

    /// Counts a warning or rejects, by the issue. Readers call this for
    /// content that has no statement.
    pub(super) fn issue(&mut self, issue: Issue, detail: impl FnOnce() -> String) -> Result {
        if issue.rejects() {
            return Err(ImportError::rejected(issue, detail()));
        }
        self.report.warn(issue, detail);
        Ok(())
    }

    /// Builds a temporary log.
    pub(super) fn finish(self) -> Result<(OCEL, Report)> {
        self.finish_with(|builder| Ok(builder.build_reporting()?))
    }

    /// Builds a log in the new directory `dir`.
    pub(super) fn finish_in(self, dir: &Path) -> Result<(OCEL, Report)> {
        self.finish_with(|builder| Ok(builder.write_reporting(dir)?))
    }

    fn finish_with(
        mut self,
        build: impl FnOnce(OCELBuilder) -> Result<(OCEL, Findings)>,
    ) -> Result<(OCEL, Report)> {
        let builder = self.builder.expect("no method of the builder is running");
        let (ocel, findings) = build(builder)?;
        self.report.add_findings(findings);
        Ok((ocel, self.report))
    }

    /// Calls the builder, whose methods consume it and return it.
    fn build(&mut self, step: impl FnOnce(OCELBuilder) -> OCELBuilder) {
        self.builder = self.builder.take().map(step);
    }
}

/// Declarations.
impl Loader {
    fn types(&mut self, kind: Kind) -> &mut Types {
        match kind {
            Kind::Event => &mut self.event_types,
            Kind::Object => &mut self.object_types,
        }
    }

    /// Declares a type. A second declaration of one name is merged.
    fn declare_type(&mut self, kind: Kind, name: &str) -> Result {
        if self.types(kind).contains_key(name) {
            return self.issue(Issue::DuplicateDeclaration, || {
                format!("{} {name:?} declared twice", noun(kind))
            });
        }
        self.types(kind).insert(name.to_owned(), HashMap::new());
        match kind {
            Kind::Event => self.build(|b| b.activity(name)),
            Kind::Object => self.build(|b| b.otype(name)),
        }
        Ok(())
    }

    fn declare_attribute(
        &mut self,
        kind: Kind,
        owner: &str,
        name: &str,
        data_type: &str,
    ) -> Result {
        let place = || format!("{} {owner:?}, attribute {name:?}", noun(kind));
        let Some(t) = DataType::ALL.into_iter().find(|t| t.name() == data_type) else {
            return self.issue(Issue::UnknownDataType, || {
                format!("{}: {data_type:?}", place())
            });
        };
        let attributes = self.types(kind).entry(owner.to_owned()).or_default();
        if let Some(&old) = attributes.get(name) {
            let issue = if old == t {
                Issue::DuplicateDeclaration
            } else {
                Issue::ConflictingDeclaration
            };
            return self.issue(issue, || format!("{} declared twice", place()));
        }
        attributes.insert(name.to_owned(), t);
        match kind {
            Kind::Event => self.build(|b| b.event_field(owner, name, t)),
            Kind::Object => self.build(|b| b.object_field(owner, name, t)),
        }
        Ok(())
    }

    /// Declares the type of a record if the file does not.
    fn require_type(&mut self, kind: Kind, name: &str) -> Result {
        if self.types(kind).contains_key(name) {
            return Ok(());
        }
        self.issue(Issue::UndeclaredType, || format!("{} {name:?}", noun(kind)))?;
        self.declare_type(kind, name)
    }
}

/// Values and times. `place` names the record in messages.
impl Loader {
    fn event_value(&mut self, event: &str, activity: &str, name: &str, value: Raw<'_>) -> Result {
        let Some(t) = data_type(&self.event_types, activity, name) else {
            return self.issue(Issue::UndeclaredAttribute, || {
                format!("event {event:?}: {name:?} is not declared on {activity:?}")
            });
        };
        let place = || format!("event {event:?}, attribute {name:?}");
        self.with_value(t, value, place, |b, v| b.event_value(event, name, v))
    }

    fn object_value(
        &mut self,
        object: &str,
        otype: &str,
        name: &str,
        time: Option<&str>,
        value: Raw<'_>,
    ) -> Result {
        let Some(t) = data_type(&self.object_types, otype, name) else {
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
        self.with_value(t, value, place, |b, v| b.object_value(object, name, at, v))
    }

    /// Reads a value as its declared type and adds it to the builder with
    /// `add`. A null adds nothing.
    fn with_value(
        &mut self,
        t: DataType,
        raw: Raw<'_>,
        place: impl Fn() -> String,
        add: impl FnOnce(OCELBuilder, Value<'_>) -> OCELBuilder,
    ) -> Result {
        let mut text = String::new();
        let value = match (t, raw) {
            (_, Raw::Null) => return Ok(()),
            (DataType::Time, Raw::Text(s)) => Some(Value::Time(self.time(s, &place)?)),
            _ => convert(raw, t, &mut text),
        };
        let Some(value) = value else {
            let detail = format!("{}: {raw:?} is not {t:?}", place());
            return Err(ImportError::rejected(Issue::ValueType, detail));
        };
        self.build(|b| add(b, value));
        Ok(())
    }

    fn time(&mut self, text: &str, place: impl Fn() -> String) -> Result<Timestamp> {
        let detail = || format!("{}: {text:?}", place());
        let Some(parsed) = time::parse(text) else {
            return Err(ImportError::rejected(Issue::Time, detail()));
        };
        if !parsed.zoned && !self.zoneless_is_utc {
            self.issue(Issue::LocalTime, detail)?;
        }
        if parsed.truncated {
            self.issue(Issue::SubMicrosecond, detail)?;
        }
        Ok(Timestamp::from_unix_micros(parsed.micros))
    }
}

/// What messages call a type of this kind.
fn noun(kind: Kind) -> &'static str {
    match kind {
        Kind::Event => "event type",
        Kind::Object => "object type",
    }
}

/// The data type of the attribute `name` of the type `owner`.
fn data_type(types: &Types, owner: &str, name: &str) -> Option<DataType> {
    types.get(owner)?.get(name).copied()
}

/// Reads a value as the type `t`, or returns `None` if it is not one. Text
/// made from another type goes into `text`.
fn convert<'a>(raw: Raw<'a>, t: DataType, text: &'a mut String) -> Option<Value<'a>> {
    match (t, raw) {
        (DataType::String, Raw::Text(s)) => Some(Value::String(s)),
        (DataType::String, raw) => {
            *text = match raw {
                Raw::Integer(i) => i.to_string(),
                Raw::Float(f) => f.to_string(),
                Raw::Boolean(b) => b.to_string(),
                Raw::Text(_) | Raw::Null => return None,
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
        _ => None,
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
