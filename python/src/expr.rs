//! What the classes in `oceldb/expr/` are made of. Python writes a path as
//! plain data, and the engine checks and runs it.

use std::sync::Arc;

use arrow_array::RecordBatchIterator;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use oceldb::QueryError;
use oceldb::plain::{self, End, Field, Included, Kind, Literal, Operand, Place, Step, Test, Turn};
use pyo3::basic::CompareOp;
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDateTime, PyDelta, PyFloat, PyInt, PyString};

use crate::convert::{micros, timestamp};
use crate::ocel::Ocel;

fn kind(name: &str) -> PyResult<Kind> {
    Ok(match name {
        "event" => Kind::Event,
        "object" => Kind::Object,
        "link" => Kind::Link,
        "relation" => Kind::Relation,
        "pair" => Kind::Pair,
        _ => return Err(PyValueError::new_err(name.to_owned())),
    })
}

fn place(name: &str) -> PyResult<Place> {
    Ok(match name {
        "object" => Place::Object,
        "source" => Place::Source,
        "target" => Place::Target,
        _ => return Err(PyValueError::new_err(name.to_owned())),
    })
}

fn end(name: &str) -> PyResult<End> {
    Ok(match name {
        "event" => End::Event,
        "object" => End::Object,
        "source" => End::Source,
        "target" => End::Target,
        _ => return Err(PyValueError::new_err(name.to_owned())),
    })
}

/// A name, and the data type if a selector chose one.
type Selector = (String, Option<String>);

fn field((name, data_type): Selector) -> PyResult<Field> {
    let data_type = data_type
        .map(|name| crate::convert::data_type(&name))
        .transpose()?;
    Ok(Field {
        name,
        data_type,
        typed: data_type.is_some(),
    })
}

/// The single record that a path from the tested one leads to.
#[pyclass(frozen, from_py_object, module = "oceldb._oceldb")]
#[derive(Clone)]
pub(crate) struct Owner(plain::Owner);

/// Whose property is read: a single record, the tested value of an attribute,
/// or the name and the kind of a record that `bind` kept.
#[derive(FromPyObject)]
pub(crate) enum Whose {
    Record(Owner),
    Value(Scope),
    Bound(String, String),
}

impl Whose {
    fn owner(self) -> PyResult<plain::Owner> {
        Ok(match self {
            Self::Record(owner) => owner.0,
            Self::Value(scope) => plain::Owner::Tested(scope.0),
            Self::Bound(name, of) => plain::Owner::Bound(name, kind(&of)?),
        })
    }
}

#[pyclass(frozen, from_py_object, module = "oceldb._oceldb")]
#[derive(Clone)]
pub(crate) struct Scope(plain::Scope);

#[pymethods]
impl Scope {
    #[new]
    fn new() -> Self {
        Self(plain::Scope::new())
    }
}

/// Which events of an object belong to its trace.
#[pyclass(frozen, from_py_object, module = "oceldb._oceldb")]
#[derive(Clone)]
pub(crate) struct Trace(plain::Trace);

#[pymethods]
impl Trace {
    #[new]
    fn new() -> Self {
        Self(plain::Trace::default())
    }

    fn keep(&self, scope: Scope, condition: Condition) -> Self {
        let mut trace = self.0.clone();
        trace.0.push((scope.0, Arc::new(condition.0.test)));
        Self(trace)
    }
}

#[pyclass(frozen, from_py_object, module = "oceldb._oceldb")]
#[derive(Clone)]
pub(crate) struct Path(pub(crate) plain::Path);

#[pymethods]
impl Path {
    #[new]
    fn new(start: &str) -> PyResult<Self> {
        Ok(Self(plain::Path::new(kind(start)?)))
    }

    fn is_start(&self) -> bool {
        self.0.steps.is_empty()
    }

    fn preimage(&self, of: &str) -> PyResult<Self> {
        Ok(Self(self.0.then(Step::Preimage(end(of)?))))
    }

    fn image(&self, under: &str) -> PyResult<Self> {
        Ok(Self(self.0.then(Step::Image(end(under)?))))
    }

    fn pairs(&self, trace: Trace) -> Self {
        Self(self.0.then(Step::Pairs(trace.0)))
    }

    fn nth(&self, n: usize, trace: Trace) -> Self {
        Self(self.0.then(Step::Nth(n, trace.0)))
    }

    fn last(&self, trace: Trace) -> Self {
        Self(self.0.then(Step::Last(trace.0)))
    }

    fn at(&self, place: &str) -> PyResult<Self> {
        Ok(Self(self.0.then(Step::At(self::place(place)?))))
    }

    /// The record at the end, or none if the path leads to a set.
    fn owner(&self, scope: Scope) -> Option<Owner> {
        self.0.owner(scope.0).map(Owner)
    }

    fn turn(&self, turn: &str) -> PyResult<Self> {
        let turn = match turn {
            "next" => Turn::Next,
            "later" => Turn::Later,
            _ => return Err(PyValueError::new_err(turn.to_owned())),
        };
        Ok(Self(self.0.then(Step::Turn(turn))))
    }

    fn keep(&self, scope: Scope, condition: Condition) -> Self {
        Self(self.0.then(Step::Keep(scope.0, Arc::new(condition.0.test))))
    }

    #[pyo3(signature = (start, origin, path, max_depth))]
    fn repeat(&self, start: Scope, origin: Scope, path: Path, max_depth: Option<usize>) -> Self {
        let max_depth = max_depth.unwrap_or(usize::MAX);
        let (start, origin, path) = (start.0, origin.0, path.0);
        let repeat = plain::Repeat {
            start,
            origin,
            path,
            max_depth,
        };
        Self(self.0.then(Step::Repeat(Arc::new(repeat))))
    }

    fn bind(&self, name: String, included: Vec<(Selector, Option<Scalar>)>) -> PyResult<Self> {
        let included = included.into_iter().map(|(selector, time)| {
            Ok(Included {
                field: field(selector)?,
                time: time.map(|t| t.0),
            })
        });
        let included = included.collect::<PyResult<_>>()?;
        Ok(Self(
            self.0.then(Step::Bind(plain::Bound { name, included })),
        ))
    }
}

/// True, false or unknown for each record. Combine conditions with ``&``,
/// ``|`` and ``~``.
#[pyclass(frozen, from_py_object, module = "oceldb.expr")]
#[derive(Clone)]
pub(crate) struct Condition(oceldb::expr::Condition);

impl Condition {
    fn new(test: Test) -> Self {
        Self(oceldb::expr::Condition::new(test))
    }
}

#[pymethods]
impl Condition {
    fn __and__(&self, other: Self) -> Self {
        Self(self.0.clone().and(other.0))
    }

    fn __or__(&self, other: Self) -> Self {
        Self(self.0.clone().or(other.0))
    }

    fn __invert__(&self) -> Self {
        Self(!self.0.clone())
    }

    fn __bool__(&self) -> PyResult<bool> {
        Err(PyTypeError::new_err(
            "a condition has no truth value before the query runs. Use `&`, `|` and `~` \
             instead of `and`, `or` and `not`, with parentheses around each comparison, \
             and is_in(...) instead of `in`",
        ))
    }
}

/// A property or a value, which a comparison turns into a condition.
#[pyclass(frozen, from_py_object, module = "oceldb.expr")]
#[derive(Clone)]
pub(crate) struct Scalar(Operand);

#[pyfunction]
pub(crate) fn literal(value: &Bound<'_, PyAny>) -> PyResult<Scalar> {
    if let Ok(scalar) = value.extract::<Scalar>() {
        return Ok(scalar);
    }
    let literal = if value.is_instance_of::<PyBool>() {
        Literal::Boolean(value.extract()?)
    } else if value.is_instance_of::<PyInt>() {
        Literal::Integer(value.extract()?)
    } else if value.is_instance_of::<PyFloat>() {
        Literal::Float(value.extract()?)
    } else if value.is_instance_of::<PyString>() {
        Literal::String(value.extract()?)
    } else if let Ok(time) = value.cast::<PyDateTime>() {
        Literal::Time(timestamp(time)?)
    } else if value.is_none() {
        let message = "a comparison with None is never true. Use is_null() or is_not_null()";
        return Err(PyTypeError::new_err(message));
    } else {
        let name = value.get_type().name()?;
        return Err(PyTypeError::new_err(format!(
            "cannot compare with a value of type {name}"
        )));
    };
    Ok(Scalar(Operand::Literal(literal)))
}

#[pymethods]
impl Scalar {
    fn __richcmp__(&self, other: &Bound<'_, PyAny>, op: CompareOp) -> PyResult<Condition> {
        let (left, right) = (self.0.clone(), literal(other)?.0);
        Ok(Condition::new(match op {
            CompareOp::Eq => Test::In(left, vec![right]),
            CompareOp::Ne => Test::Not(Box::new(Test::In(left, vec![right]))),
            CompareOp::Lt => Test::Less(left, right),
            CompareOp::Le => Test::LessOrEqual(left, right),
            CompareOp::Gt => Test::Less(right, left),
            CompareOp::Ge => Test::LessOrEqual(right, left),
        }))
    }

    fn is_in(&self, values: &Bound<'_, PyAny>) -> PyResult<Condition> {
        if values.is_instance_of::<PyString>() {
            return Err(PyTypeError::new_err(
                "is_in needs several values, such as a list",
            ));
        }
        let values = values.try_iter()?.map(|v| Ok(literal(&v?)?.0));
        Ok(Condition::new(Test::In(
            self.0.clone(),
            values.collect::<PyResult<_>>()?,
        )))
    }

    fn is_null(&self) -> Condition {
        Condition::new(Test::IsNull(self.0.clone()))
    }

    fn is_not_null(&self) -> Condition {
        self.is_null().__invert__()
    }

    fn __add__(&self, by: &Bound<'_, PyDelta>) -> PyResult<Self> {
        Ok(self.shifted(micros(by)?))
    }

    fn __sub__(&self, by: &Bound<'_, PyDelta>) -> PyResult<Self> {
        Ok(self.shifted(micros(by)?.saturating_neg()))
    }
}

impl Scalar {
    fn shifted(&self, by: i64) -> Self {
        Self(Operand::Shifted(Box::new(self.0.clone()), by))
    }
}

#[pyfunction]
pub(crate) fn read(whose: Whose, name: &str) -> PyResult<Scalar> {
    let property = match name {
        "id" => plain::Property::Id,
        "activity" => plain::Property::Activity,
        "otype" => plain::Property::OType,
        "time" => plain::Property::Time,
        "qualifier" => plain::Property::Qualifier,
        "value" => plain::Property::Value,
        _ => return Err(PyValueError::new_err(name.to_owned())),
    };
    Ok(Scalar(Operand::Property(whose.owner()?, property)))
}

#[pyfunction]
pub(crate) fn field_value(whose: Whose, selector: Selector) -> PyResult<Scalar> {
    Ok(Scalar(Operand::Value(whose.owner()?, field(selector)?)))
}

#[pyfunction]
pub(crate) fn value_at(
    whose: Whose,
    selector: Selector,
    time: &Bound<'_, PyAny>,
) -> PyResult<Scalar> {
    let time = Box::new(literal(time)?.0);
    Ok(Scalar(Operand::ValueAt(
        whose.owner()?,
        field(selector)?,
        time,
    )))
}

#[pyfunction]
pub(crate) fn count(scope: Scope, path: Path, min: usize, max: Option<usize>) -> Condition {
    Condition::new(Test::Count(scope.0, path.0, min, max.unwrap_or(usize::MAX)))
}

#[pyfunction]
pub(crate) fn any(
    whose: Whose,
    selector: Selector,
    scope: Scope,
    test: Condition,
) -> PyResult<Condition> {
    let test = Box::new(test.0.test);
    Ok(Condition::new(Test::Any(
        whose.owner()?,
        field(selector)?,
        scope.0,
        test,
    )))
}

create_exception!(
    oceldb,
    PlanError,
    PyValueError,
    "A step or condition does not fit the log. Nothing was read."
);

/// Records as columns in Arrow memory, which other libraries read directly.
///
/// Pass it to ``polars.DataFrame``, ``pandas.DataFrame.from_arrow`` or
/// ``pyarrow.table``.
#[pyclass(frozen, module = "oceldb.query")]
pub(crate) struct RecordBatch(pub(crate) arrow_array::RecordBatch);

fn arrow_error(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

#[pymethods]
impl RecordBatch {
    fn __len__(&self) -> usize {
        self.0.num_rows()
    }

    fn __repr__(&self) -> String {
        let schema = self.0.schema();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        format!(
            "RecordBatch({} rows: {})",
            self.0.num_rows(),
            names.join(", ")
        )
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let batches = RecordBatchIterator::new([Ok(self.0.clone())], self.0.schema());
        let stream = FFI_ArrowArrayStream::new(Box::new(batches));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

#[pyfunction]
pub(crate) fn collect(py: Python<'_>, path: Path, ocel: &Ocel) -> PyResult<RecordBatch> {
    let batch = py.detach(|| plain::collect(&path.0, &ocel.0));
    batch.map(RecordBatch).map_err(|error| match error {
        QueryError::Plan(plan) => PlanError::new_err(plan.to_string()),
        error => arrow_error(error),
    })
}
