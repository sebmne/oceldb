//! The log `(A, T, E, O, L, R, F_E, F_O, V, H, Φ, Δ)` of `docs/ocel.md`.

use std::io;
use std::path::Path;

use tempfile::TempDir;

use super::fields::{EventValues, Histories};
use super::{A, Data, E, FE, FO, Fields, Func, H, Interval, Key, L, Monotone, Names, O, Q, R, T};
use crate::store::{Column, VERIFY, check_format, invalid};
use crate::{EffectiveTime, Timestamp, Value};

/// All sets of a log and the functions between them.
///
/// Each function is a field, so that `log.event.preimage(&s)` can use it as
/// a whole. A method of the same name applies it: `log.event(l)`.
pub(crate) struct Log {
    // The sets. Each one is numbered from zero in the order of the log.
    pub(crate) activities: Interval<A>,
    pub(crate) otypes: Interval<T>,
    pub(crate) events: Interval<E>,
    pub(crate) objects: Interval<O>,
    pub(crate) links: Interval<L>,
    pub(crate) relations: Interval<R>,
    pub(crate) qualifiers: Interval<Q>,
    pub(crate) assignments: Interval<H>,

    // Φ, the functions between them.
    pub(crate) activity: Func<E, A>,
    pub(crate) otype: Monotone<O, T>,
    pub(crate) event: Monotone<L, E>,
    pub(crate) object: Func<L, O>,
    pub(crate) source: Monotone<R, O>,
    pub(crate) target: Func<R, O>,
    pub(crate) link_qualifier: Data<L, Option<Key<Q>>>,
    pub(crate) relation_qualifier: Data<R, Option<Key<Q>>>,
    pub(crate) for_object: Data<H, Key<O>>,
    pub(crate) object_field: Monotone<H, FO>,

    // Δ, the functions into plain values.
    pub(crate) event_id: Names<E>,
    pub(crate) object_id: Names<O>,
    pub(crate) activity_name: Names<A>,
    pub(crate) otype_name: Names<T>,
    pub(crate) qualifier_name: Names<Q>,
    /// Events are sorted by it.
    pub(crate) time: Data<E, Timestamp>,
    pub(crate) at: Data<H, EffectiveTime>,

    // The sets F_E and F_O with their functions, and the values.
    pub(crate) event_fields: Fields<FE, A>,
    pub(crate) object_fields: Fields<FO, T>,
    event_values: EventValues,
    histories: Histories,

    /// Deletes a temporary log when it is dropped.
    _temporary: Option<TempDir>,
}

impl Log {
    /// Maps the files of a log. The files have to stay as they are until
    /// the log is dropped, see [`OCEL::open`](crate::OCEL::open).
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        check_format(dir)?;
        let file = |name: &str| dir.join(name);
        let count = |name| Ok::<_, io::Error>(Column::<u32>::open(&file(name))?.len());

        let activity_name = Names::open(&file("activities"), "name")?;
        let otype_name = Names::open(&file("otypes"), "name")?;
        let qualifier_name = Names::open(&file("qualifiers"), "name")?;
        let event_id = Names::open(&file("events"), "id")?;
        let object_id = Names::open(&file("objects"), "id")?;
        let (a, t, q) = (
            activity_name.domain(),
            otype_name.domain(),
            qualifier_name.domain(),
        );
        let (e, o) = (event_id.domain(), object_id.domain());
        let l = Interval::first(count("links/event")?);
        let r = Interval::first(count("relations/source")?);
        let h = Interval::first(count("object_values/object")?);

        let object = Func::open(&file("links/object"), l, o)?;
        let event = Monotone::open(&file("links/event"), l, e)?;
        let target = Func::open(&file("relations/target"), r, o)?;
        let source = Monotone::open(&file("relations/source"), r, o)?;
        let event_fields = Fields::open(&file("event_fields"), a)?;
        let object_fields: Fields<FO, T> = Fields::open(&file("object_fields"), t)?;
        let log = Self {
            activities: a,
            otypes: t,
            events: e,
            objects: o,
            links: l,
            relations: r,
            qualifiers: q,
            assignments: h,
            activity: Func::open(&file("events/activity"), e, a)?,
            otype: Monotone::open(&file("objects/otype"), o, t)?,
            event: event.along(&file("links/object.event"), &object)?,
            object,
            source: source.along(&file("relations/target.source"), &target)?,
            target,
            link_qualifier: Data::open(&file("links/qualifier"), l)?,
            relation_qualifier: Data::open(&file("relations/qualifier"), r)?,
            for_object: Data::open(&file("object_values/object"), h)?,
            object_field: Monotone::open(
                &file("object_values/field"),
                h,
                object_fields.owner.domain(),
            )?,
            event_id,
            object_id,
            activity_name,
            otype_name,
            qualifier_name,
            time: Data::open(&file("events/time"), e)?,
            at: Data::open(&file("object_values/at"), h)?,
            event_fields,
            object_fields,
            event_values: EventValues::open(dir)?,
            histories: Histories::open(dir)?,
            _temporary: None,
        };
        log.event_values.check(&log, dir)?;
        log.histories.check(&log, dir)?;
        if VERIFY {
            log.check(dir)?;
        }
        Ok(log)
    }

    /// Like [`Self::open`], for a log that is deleted when it is dropped.
    pub(crate) fn open_temporary(dir: TempDir) -> io::Result<Self> {
        let mut log = Self::open(dir.path())?;
        log._temporary = Some(dir);
        Ok(log)
    }

    /// Checks what no function can check on its own.
    fn check(&self, dir: &Path) -> io::Result<()> {
        if !self.time.slice(self.events).is_sorted() {
            return Err(invalid(dir, "events are not in time order"));
        }
        let is_known = |q: Option<Key<Q>>| q.is_none_or(|q| q.index() < self.qualifiers.len());
        if !(self.links.iter()).all(|l| is_known(self.link_qualifier(l)))
            || !(self.relations.iter()).all(|r| is_known(self.relation_qualifier(r)))
        {
            return Err(invalid(dir, "unknown qualifier"));
        }
        Ok(())
    }
}

/// `f(x)` for each function `f` of the log.
impl Log {
    #[inline]
    pub(crate) fn activity(&self, e: Key<E>) -> Key<A> {
        self.activity.of(e)
    }

    #[inline]
    pub(crate) fn otype(&self, o: Key<O>) -> Key<T> {
        self.otype.of(o)
    }

    #[inline]
    pub(crate) fn event(&self, l: Key<L>) -> Key<E> {
        self.event.of(l)
    }

    #[inline]
    pub(crate) fn object(&self, l: Key<L>) -> Key<O> {
        self.object.of(l)
    }

    #[inline]
    pub(crate) fn source(&self, r: Key<R>) -> Key<O> {
        self.source.of(r)
    }

    #[inline]
    pub(crate) fn target(&self, r: Key<R>) -> Key<O> {
        self.target.of(r)
    }

    #[inline]
    pub(crate) fn link_qualifier(&self, l: Key<L>) -> Option<Key<Q>> {
        self.link_qualifier.of(l)
    }

    #[inline]
    pub(crate) fn relation_qualifier(&self, r: Key<R>) -> Option<Key<Q>> {
        self.relation_qualifier.of(r)
    }

    #[inline]
    pub(crate) fn for_object(&self, h: Key<H>) -> Key<O> {
        self.for_object.of(h)
    }

    #[inline]
    pub(crate) fn object_field(&self, h: Key<H>) -> Key<FO> {
        self.object_field.of(h)
    }

    #[inline]
    pub(crate) fn event_id(&self, e: Key<E>) -> &str {
        self.event_id.of(e)
    }

    #[inline]
    pub(crate) fn object_id(&self, o: Key<O>) -> &str {
        self.object_id.of(o)
    }

    #[inline]
    pub(crate) fn activity_name(&self, a: Key<A>) -> &str {
        self.activity_name.of(a)
    }

    #[inline]
    pub(crate) fn otype_name(&self, t: Key<T>) -> &str {
        self.otype_name.of(t)
    }

    #[inline]
    pub(crate) fn qualifier_name(&self, q: Key<Q>) -> &str {
        self.qualifier_name.of(q)
    }

    #[inline]
    pub(crate) fn time(&self, e: Key<E>) -> Timestamp {
        self.time.of(e)
    }

    #[inline]
    pub(crate) fn at(&self, h: Key<H>) -> EffectiveTime {
        self.at.of(h)
    }

    /// `value: H → W`
    #[inline(always)]
    pub(crate) fn object_value(&self, h: Key<H>) -> Value<'_> {
        let f = self.object_field(h);
        self.histories
            .value(h, f, self.object_fields.data_type.of(f))
    }
}

/// Functions of two or three arguments, which follow from the others.
impl Log {
    /// The value of a field of the event's activity, if it has one.
    #[inline(always)]
    pub(crate) fn event_value(&self, e: Key<E>, f: Key<FE>) -> Option<Value<'_>> {
        self.event_values
            .get(e, f, self.event_fields.data_type.of(f))
    }

    /// `forObject⁻¹({o}) ∩ objectField⁻¹({f})`, ordered by time, for a field
    /// of the object's type.
    #[inline(always)]
    pub(crate) fn history(&self, o: Key<O>, f: Key<FO>) -> Interval<H> {
        // Objects are sorted by type, so this is its place in the type.
        let rank = o.pos() - self.otype.interval(self.otype(o)).range().start;
        self.histories.get(f, rank)
    }

    /// The last value that was assigned until `t`.
    #[inline(always)]
    pub(crate) fn value_at(&self, o: Key<O>, f: Key<FO>, t: Timestamp) -> Option<Value<'_>> {
        let history = self.history(o, f);
        let (times, t) = (self.at.slice(history), t.as_unix_micros());
        // Counting a short history is faster than a binary search, which
        // has to wait for each step before it can read the next time.
        let past = match times.len() {
            ..=128 => times.iter().map(|&at| usize::from(at <= t)).sum(),
            _ => times.partition_point(|&at| at <= t),
        };
        let last = history.iter().nth(past.checked_sub(1)?)?;
        Some(
            self.histories
                .value(last, f, self.object_fields.data_type.of(f)),
        )
    }
}
