//! Parse the timestamps of every exchange format.
//!
//! All accepted forms use the proleptic Gregorian calendar.
//!
//! ```text
//! 2022-01-09                      a date: midnight
//! 2022-01-09T15:00                minutes
//! 2022-01-09 15:00:00             a space instead of T
//! 2022-01-09T15:00:00.123456789   any number of fraction digits
//! ...Z  ...+01:00  ...+0100  ...+01  ... UTC   a zone
//! +10000-01-01T00:00:00Z          an expanded year, beyond 0000 to 9999
//!
//! Sun Jan 09 2022 15:00:00 GMT+0100 (Central European Standard Time)
//!                                 JavaScript's Date.toString()
//! ```
//!
//! The parser assumes UTC when the zone is absent and truncates fractions
//! to microseconds. The caller decides which conversions warrant a warning.
//!
//! Writing is [`Timestamp`](crate::Timestamp)'s `Display`, which every
//! exporter uses.

/// A parsed timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Parsed {
    /// Microseconds since the Unix epoch, UTC.
    pub(super) micros: i64,
    /// The text named a zone.
    pub(super) zoned: bool,
    /// Nonzero digits beyond microseconds were cut off.
    pub(super) truncated: bool,
}

/// Parses a timestamp, or returns `None` if the text is not one.
pub(super) fn parse(text: &str) -> Option<Parsed> {
    match text.as_bytes().first()? {
        b'A'..=b'Z' => javascript(text),
        _ => iso(text),
    }
}

/// Parses the forms of ISO 8601.
fn iso(text: &str) -> Option<Parsed> {
    let mut s = Scanner(text.as_bytes());
    let year = s.year()?;
    s.byte(b'-')?;
    let month = s.digits(2)?;
    s.byte(b'-')?;
    let day = s.digits(2)?;
    let (mut hour, mut minute, mut second, mut micros, mut truncated) = (0, 0, 0, 0, false);
    if matches!(s.peek(), Some(b'T' | b't' | b' ')) && s.0.get(1).is_some_and(u8::is_ascii_digit) {
        s.0 = &s.0[1..];
        hour = s.digits(2)?;
        s.byte(b':')?;
        minute = s.digits(2)?;
        if s.peek() == Some(b':') {
            s.0 = &s.0[1..];
            second = s.digits(2)?;
            if matches!(s.peek(), Some(b'.' | b',')) {
                s.0 = &s.0[1..];
                (micros, truncated) = s.fraction()?;
            }
        }
    }
    let (offset, zoned) = s.zone()?;
    if !s.0.is_empty() {
        return None;
    }
    let seconds = local_seconds((year, month, day), (hour, minute, second))? - offset;
    Some(Parsed {
        micros: i64::try_from(i128::from(seconds) * 1_000_000 + i128::from(micros)).ok()?,
        zoned,
        truncated,
    })
}

/// Parses what `Date.toString()` returns in JavaScript. Some published logs
/// contain it. The name of the zone at the end depends on the language of
/// the computer, but the offset before it says everything.
fn javascript(text: &str) -> Option<Parsed> {
    const DAYS: [&[u8]; 7] = [b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat", b"Sun"];
    const MONTHS: [&[u8]; 12] = [
        b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov",
        b"Dec",
    ];
    let mut s = Scanner(text.as_bytes());
    s.name(&DAYS)?;
    s.byte(b' ')?;
    let month = s.name(&MONTHS)? + 1;
    s.byte(b' ')?;
    let day = s.digits(2)?;
    s.byte(b' ')?;
    let year = s.year()?;
    s.byte(b' ')?;
    let hour = s.digits(2)?;
    s.byte(b':')?;
    let minute = s.digits(2)?;
    s.byte(b':')?;
    let second = s.digits(2)?;
    s.name(&[b" GMT"])?;
    let (zone, name) = s.0.split_at_checked(5)?;
    if !name.is_empty() && !(name.starts_with(b" (") && name.ends_with(b")")) {
        return None;
    }
    let (offset, zoned) = Scanner(zone).zone()?;
    let seconds = local_seconds((year, month, day), (hour, minute, second))? - offset;
    Some(Parsed {
        micros: seconds.checked_mul(1_000_000)?,
        zoned,
        truncated: false,
    })
}

/// Seconds from 1970 to a date and time of day in the same zone, or `None`
/// if the calendar or the clock does not have them.
fn local_seconds(
    (year, month, day): (i64, u32, u32),
    (hour, minute, second): (u32, u32, u32),
) -> Option<i64> {
    let date = (1..=12).contains(&month) && (1..=days_in_month(year, month)).contains(&day);
    if !date || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let time = i64::from(hour * 3600 + minute * 60 + second);
    Some(days_from_civil(year, month, day) * 86_400 + time)
}

/// Consumes an ASCII date or timestamp from left to right without allocating.
struct Scanner<'a>(&'a [u8]);

impl Scanner<'_> {
    /// Inspects the next byte without consuming a possible delimiter.
    fn peek(&self) -> Option<u8> {
        self.0.first().copied()
    }

    /// Advances by one byte only on a match, leaving optional suffixes untouched.
    fn byte(&mut self, b: u8) -> Option<()> {
        (self.peek()? == b).then(|| self.0 = &self.0[1..])
    }

    /// Consumes one of these names and returns its index.
    fn name(&mut self, names: &[&[u8]]) -> Option<u32> {
        let i = names.iter().position(|name| self.0.starts_with(name))?;
        self.0 = &self.0[names[i].len()..];
        Some(i as u32)
    }

    /// Four digits, or a sign and four to six digits (ISO 8601's expanded
    /// years, for times beyond 9999).
    fn year(&mut self) -> Option<i64> {
        let sign = match self.peek()? {
            b'+' => 1,
            b'-' => -1,
            _ => return self.digits(4).map(i64::from),
        };
        self.0 = &self.0[1..];
        let n = self.0.iter().take_while(|d| d.is_ascii_digit()).count();
        if !(4..=6).contains(&n) {
            return None;
        }
        self.digits(n).map(|y| sign * i64::from(y))
    }

    /// Exactly `n` decimal digits.
    fn digits(&mut self, n: usize) -> Option<u32> {
        let head = self.0.get(..n)?;
        let mut v = 0;
        for &d in head {
            if !d.is_ascii_digit() {
                return None;
            }
            v = v * 10 + u32::from(d - b'0');
        }
        self.0 = &self.0[n..];
        Some(v)
    }

    /// One or more fraction digits: microseconds, and whether nonzero
    /// digits were cut off.
    fn fraction(&mut self) -> Option<(u32, bool)> {
        let n = self.0.iter().take_while(|d| d.is_ascii_digit()).count();
        if n == 0 {
            return None;
        }
        let (digits, rest) = self.0.split_at(n);
        let mut micros = 0;
        for i in 0..6 {
            micros = micros * 10 + digits.get(i).map_or(0, |d| u32::from(d - b'0'));
        }
        let truncated = digits.iter().skip(6).any(|&d| d != b'0');
        self.0 = rest;
        Some((micros, truncated))
    }

    /// An optional zone: its offset in seconds, and whether there was one.
    fn zone(&mut self) -> Option<(i64, bool)> {
        let rest = self.0;
        if rest.is_empty() {
            return Some((0, false));
        }
        if rest.eq_ignore_ascii_case(b"z")
            || rest.eq_ignore_ascii_case(b"utc")
            || rest.eq_ignore_ascii_case(b" utc")
        {
            self.0 = &[];
            return Some((0, true));
        }
        let sign = match rest[0] {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        self.0 = &rest[1..];
        let hours = self.digits(2)?;
        let minutes = match self.peek() {
            None => 0,
            Some(b':') => {
                self.0 = &self.0[1..];
                self.digits(2)?
            }
            Some(_) => self.digits(2)?,
        };
        if hours > 23 || minutes > 59 {
            return None;
        }
        Some((sign * i64::from(hours * 3600 + minutes * 60), true))
    }
}

/// Applies the Gregorian century rule to the proleptic calendar.
fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// Returns the day bound for a month in `1..=12`, including leap days.
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
