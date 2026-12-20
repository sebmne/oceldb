//! Values, times and text between Rust and Python.

use std::fmt::Display;

use oceldb::{EffectiveTime, FieldError, Timestamp, Value, Values};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyKeyError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDateTime, PyDelta, PyDict, PyTzInfo};

const DAY: i64 = 86_400_000_000;
const SECOND: i64 = 1_000_000;

fn epoch(py: Python<'_>) -> PyResult<Bound<'_, PyDateTime>> {
    let utc = PyTzInfo::utc(py)?.to_owned();
    PyDateTime::new(py, 1970, 1, 1, 0, 0, 0, 0, Some(&utc))
}

/// An aware `datetime` in UTC. Python raises `OverflowError` outside of the
/// years 1 to 9999.
pub(crate) fn datetime(py: Python<'_>, time: Timestamp) -> PyResult<Bound<'_, PyAny>> {
    let micros = time.as_unix_micros();
    let (day, rest) = (micros.div_euclid(DAY), micros.rem_euclid(DAY));
    // An i64 of microseconds has at most 106,751,992 days.
    let (seconds, micros) = (rest / SECOND, rest % SECOND);
    let since = PyDelta::new(py, day as i32, seconds as i32, micros as i32, false)?;
    epoch(py)?.add(since)
}

/// The instant of an aware `datetime`.
pub(crate) fn timestamp(time: &Bound<'_, PyDateTime>) -> PyResult<Timestamp> {
    if time.call_method0("utcoffset")?.is_none() {
        let message = "the datetime needs a time zone, such as datetime.timezone.utc";
        return Err(PyValueError::new_err(message));
    }
    let since = time.sub(epoch(time.py())?)?;
    let part = |name: &str| since.getattr(name)?.extract::<i64>();
    let micros = part("days")? * DAY + part("seconds")? * SECOND + part("microseconds")?;
    Ok(Timestamp::from_unix_micros(micros))
}

pub(crate) fn value<'py>(py: Python<'py>, value: Value<'_>) -> PyResult<Bound<'py, PyAny>> {
    match value {
        Value::Integer(v) => v.into_bound_py_any(py),
        Value::Float(v) => v.into_bound_py_any(py),
        Value::Boolean(v) => v.into_bound_py_any(py),
        Value::String(v) => v.into_bound_py_any(py),
        Value::Time(v) => datetime(py, v),
    }
}

/// A `dict` from field name to value, in declaration order.
pub(crate) fn values<'py>(py: Python<'py>, values: Values<'_>) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for (field, v) in values {
        dict.set_item(field.name(), value(py, v)?)?;
    }
    Ok(dict)
}

/// A `datetime`, or `None` for an initial value.
pub(crate) fn effective(py: Python<'_>, time: EffectiveTime) -> PyResult<Option<Bound<'_, PyAny>>> {
    match time {
        EffectiveTime::Initial => Ok(None),
        EffectiveTime::At(time) => datetime(py, time).map(Some),
    }
}

pub(crate) fn field_error(error: FieldError) -> PyErr {
    PyKeyError::new_err(error.to_string())
}

/// Tables for the terminal, as wide as it is.
pub(crate) fn text(py: Python<'_>, tables: impl Display) -> PyResult<String> {
    // Without a terminal, as in a file, the width is the one of Rust.
    let size = py.import("shutil")?;
    let size = size.call_method1("get_terminal_size", ((140, 24),))?;
    let width: usize = size.getattr("columns")?.extract()?;
    // Formatting panics above the limit of 16 bits.
    let width = width.min(u16::MAX.into());
    Ok(format!("{tables:width$}"))
}

/// The same tables for Jupyter, which scroll instead of breaking lines.
pub(crate) fn html(tables: impl Display) -> String {
    let text = tables.to_string();
    let text = text.replace('&', "&amp;").replace('<', "&lt;");
    format!("<pre style=\"white-space: pre; overflow-x: auto\">{text}</pre>")
}

/// A model for Jupyter: drawn by Graphviz if its `dot` program is
/// installed, with the tables below. Without it, only the tables.
pub(crate) fn drawing(py: Python<'_>, dot: &str, tables: impl Display) -> String {
    let tables = html(tables);
    match py.detach(|| svg(dot)) {
        Some(svg) => format!(
            "<div style=\"overflow-x: auto\">{svg}</div>\
             <details><summary>tables</summary>{tables}</details>"
        ),
        None => tables,
    }
}

/// The graph drawn as SVG by `dot`, unless it can't be run.
fn svg(dot: &str) -> Option<String> {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut child = Command::new("dot")
        .arg("-Tsvg")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    // Written while dot reads, so a large graph can't block both.
    let mut input = child.stdin.take()?;
    let dot = dot.to_owned();
    let writer = std::thread::spawn(move || input.write_all(dot.as_bytes()));
    let output = child.wait_with_output().ok()?;
    writer.join().ok()?.ok()?;
    let svg = String::from_utf8(output.stdout).ok()?;
    // Jupyter needs the drawing itself, not the XML header before it.
    let start = svg.find("<svg")?;
    output.status.success().then(|| svg[start..].to_owned())
}
