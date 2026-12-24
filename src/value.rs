//! The data domains: [`Value`], [`DataType`], [`Timestamp`] and
//! [`EffectiveTime`].

use std::fmt;

/// A single typed attribute value.
///
/// Text returned by a read borrows the log. When building a log, the builder
/// copies text during the call, so the caller may reuse the input buffer.
/// The floating-point variant follows [`f64`] comparison rules, including
/// the behavior of NaN.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp, Value};
///
/// let mut note = String::from("approved");
/// let builder = OCEL::builder()
///     .event_field("review", "note", DataType::String)
///     .event("e1", "review", Timestamp::from_unix_micros(0))
///     .event_value("e1", "note", Value::String(&note));
/// note.clear();
///
/// let ocel = builder.build()?;
/// let event = ocel.event("e1").expect("review added above");
/// assert_eq!(event.value("note")?, Some(Value::String("approved")));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// A 64-bit signed integer.
    Integer(i64),
    /// A 64-bit floating-point number.
    Float(f64),
    /// A boolean.
    Boolean(bool),
    /// A UTF-8 string.
    String(&'a str),
    /// A point in time.
    Time(Timestamp),
}

/// Writes the bare value, text without quotes and floats with a fraction.
impl fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Integer(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v:?}"),
            Self::Boolean(v) => write!(f, "{v}"),
            Self::String(v) => f.write_str(v),
            Self::Time(v) => write!(f, "{v}"),
        }
    }
}

/// An instant measured in signed microseconds from the Unix epoch.
///
/// Negative values precede 1970-01-01 00:00:00 UTC. Formatting uses UTC
/// with a trailing `Z` and six fractional digits when the fraction is
/// nonzero. Years outside `0000..=9999` carry an explicit sign.
///
/// # Examples
///
/// ```
/// use oceldb::Timestamp;
///
/// let before = Timestamp::from_unix_micros(-1);
/// assert_eq!(before.to_string(), "1969-12-31T23:59:59.999999Z");
/// assert_eq!(before.as_unix_micros(), -1);
/// assert!(before < Timestamp::from_unix_micros(0));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Creates a timestamp from microseconds since the Unix epoch.
    pub const fn from_unix_micros(micros: i64) -> Self {
        Self(micros)
    }

    /// Returns the number of microseconds since the Unix epoch.
    pub const fn as_unix_micros(self) -> i64 {
        self.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let micros = self.0;
        let seconds = micros.div_euclid(1_000_000);
        let fraction = micros.rem_euclid(1_000_000);
        let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
        let s = seconds.rem_euclid(86_400);
        let (h, m, s) = (s / 3600, s / 60 % 60, s % 60);
        if (0..=9999).contains(&year) {
            write!(f, "{year:04}")?;
        } else {
            write!(f, "{year:+05}")?;
        }
        write!(f, "-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}")?;
        if fraction != 0 {
            write!(f, ".{fraction:06}")?;
        }
        f.write_str("Z")
    }
}

/// The date of a day since 1970-01-01, as (year, month, day), after
/// Howard Hinnant's algorithm.
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// The value type required by a [`Field`](crate::Field).
///
/// Each variant corresponds to the [`Value`] variant of the same name.
/// Supplying a different variant to the builder produces
/// [`BuildError::TypeMismatch`](crate::BuildError::TypeMismatch) at finalization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DataType {
    /// Values are [`Value::Integer`].
    Integer,
    /// Values are [`Value::Float`].
    Float,
    /// Values are [`Value::Boolean`].
    Boolean,
    /// Values are [`Value::String`].
    String,
    /// Values are [`Value::Time`].
    Time,
}

impl DataType {
    /// All of them, so that `ALL[t as usize]` is `t`.
    pub(crate) const ALL: [Self; 5] = [
        Self::Integer,
        Self::Float,
        Self::Boolean,
        Self::String,
        Self::Time,
    ];

    /// The name OCEL 2.0 uses, such as `integer`.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::Float => "float",
            Self::Boolean => "boolean",
            Self::Time => "time",
        }
    }
}

/// Writes the name OCEL 2.0 uses, such as `integer`.
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The instant from which an object field assignment applies.
///
/// [`Self::Initial`] sorts before every [`Timestamp`], including negative
/// timestamps. [`Self::At`] includes the specified instant. A timestamp
/// passed to [`OCELBuilder::object_value`](crate::OCELBuilder::object_value)
/// converts to `At` automatically.
///
/// OCEL exchange files can encode initial values at the Unix epoch.
/// See [`Importer::epoch_is_initial`](crate::io::import::Importer::epoch_is_initial)
/// for how to interpret those files.
///
/// # Examples
///
/// ```
/// use oceldb::{EffectiveTime, Timestamp};
///
/// let t = Timestamp::from_unix_micros(i64::MIN);
/// assert!(EffectiveTime::Initial < EffectiveTime::At(t));
/// assert_eq!(EffectiveTime::from(t), EffectiveTime::At(t));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EffectiveTime {
    /// The object's initial value, holding before every timestamp.
    Initial,
    /// A value holding from this time on, inclusive.
    At(Timestamp),
}

impl From<Timestamp> for EffectiveTime {
    fn from(time: Timestamp) -> Self {
        Self::At(time)
    }
}
