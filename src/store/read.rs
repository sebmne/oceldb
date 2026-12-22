//! Navigate a snapshot using the typed functions of the OCEL model.
//!
//! Forward functions return a key or a scalar. Inverse functions return
//! [`Keys`] for a fibre, or a [`Walk`] when the caller also needs both
//! endpoints of each occurrence. A reverse traversal must retain the
//! original occurrence key so its qualifier and identity stay the same.
//!
//! All keys must originate in this snapshot. Rank-based reads require the
//! field and the record to share an owner. The public API checks this when
//! resolving a field declaration.

use std::marker::PhantomData;
use std::ops::Range;

use super::key::{A, E, FE, FO, Key, Keys, L, O, Q, R, Rank, T};
use super::{NONE, Snapshot, count_at_most};
use crate::{DataType, EffectiveTime, Timestamp, Value};

impl Snapshot {
    // Sets and their names.

    /// Visits event keys in chronological order with insertion order breaking ties.
    #[inline]
    pub(crate) fn events(&self) -> Keys<'_, E> {
        Keys::new(0..self.events.id.len() as u32, None)
    }

    /// Visits object keys grouped by type, then in insertion order.
    #[inline]
    pub(crate) fn objects(&self) -> Keys<'_, O> {
        Keys::new(0..self.objects.id.len() as u32, None)
    }

    /// Number of recorded link occurrences, including parallel links.
    pub(crate) fn link_count(&self) -> usize {
        self.links.event.len()
    }

    /// Number of recorded relation occurrences, including parallel relations.
    pub(crate) fn relation_count(&self) -> usize {
        self.relations.source.len()
    }

    /// Visits all activity declarations, including those with no events.
    #[inline]
    pub(crate) fn activities(&self) -> Keys<'_, A> {
        Keys::new(0..self.activities.name.len() as u32, None)
    }

    /// Visits object type declarations in order of first mention.
    #[inline]
    pub(crate) fn otypes(&self) -> Keys<'_, T> {
        Keys::new(0..self.otypes.name.len() as u32, None)
    }

    /// Resolves an external event ID in the event namespace.
    #[inline]
    pub(crate) fn event(&self, id: &str) -> Option<Key<E>> {
        let e = &self.events;
        e.id_index.find(&e.id, id).map(Key::at)
    }

    /// Resolves an external object ID independently of event IDs.
    #[inline]
    pub(crate) fn object(&self, id: &str) -> Option<Key<O>> {
        let o = &self.objects;
        o.id_index.find(&o.id, id).map(Key::at)
    }

    /// Resolves an activity name using the activity catalogue's index.
    #[inline]
    pub(crate) fn activity(&self, name: &str) -> Option<Key<A>> {
        let a = &self.activities;
        a.name_index.find(&a.name, name).map(Key::at)
    }

    /// Resolves an object type name using the object type catalogue's index.
    #[inline]
    pub(crate) fn otype(&self, name: &str) -> Option<Key<T>> {
        let t = &self.otypes;
        t.name_index.find(&t.name, name).map(Key::at)
    }

    /// Borrows the external event ID at the global position `e`.
    #[inline]
    pub(crate) fn event_id(&self, e: Key<E>) -> &str {
        self.events.id.get(e.pos())
    }

    /// Borrows the external object ID at the global position `o`.
    #[inline]
    pub(crate) fn object_id(&self, o: Key<O>) -> &str {
        self.objects.id.get(o.pos())
    }

    /// Borrows the unique name of an activity declaration.
    #[inline]
    pub(crate) fn activity_name(&self, a: Key<A>) -> &str {
        self.activities.name.get(a.pos())
    }

    /// Borrows the unique name of an object type declaration.
    #[inline]
    pub(crate) fn otype_name(&self, t: Key<T>) -> &str {
        self.otypes.name.get(t.pos())
    }

    // Arrows between sorts, each with its fibres.

    /// Reads the signed UTC microseconds stored for one event.
    #[inline]
    pub(crate) fn time(&self, e: Key<E>) -> i64 {
        self.events.time.get(e.pos())
    }

    /// activity: E → A.
    #[inline]
    pub(crate) fn activity_of(&self, e: Key<E>) -> Key<A> {
        Key::at(self.events.activity.get(e.pos()))
    }

    /// activity⁻¹(a), in time order.
    #[inline]
    pub(crate) fn events_of(&self, a: Key<A>) -> Keys<'_, E> {
        self.activities.events.get(a.pos())
    }

    /// otype: O → T.
    #[inline]
    pub(crate) fn otype_of(&self, o: Key<O>) -> Key<T> {
        Key::at(self.objects.otype.get(o.pos()))
    }

    /// otype⁻¹(t), in input order.
    #[inline]
    pub(crate) fn objects_of(&self, t: Key<T>) -> Keys<'_, O> {
        self.otypes.objects.get(t.pos())
    }

    /// The place of an event within its activity.
    #[inline]
    pub(crate) fn event_rank(&self, e: Key<E>) -> Rank<E> {
        Rank::at(self.events.rank.get(e.pos()))
    }

    /// The place of an object within its type. O is sorted by type, so
    /// the rank is the distance to the start of the type's range.
    #[inline]
    pub(crate) fn object_rank(&self, o: Key<O>) -> Rank<O> {
        let start = self.otypes.objects.span(self.otype_of(o).pos()).start as u32;
        Rank::at(o.pos() - start)
    }

    /// event⁻¹(e) in L, each link with both ends.
    #[inline]
    pub(crate) fn links_of_event(&self, e: Key<E>) -> Walk<'_, L, E, O> {
        let span = self.events.links.span(e.pos());
        Walk::new(
            span,
            None,
            End::fixed(e),
            End::column(self.links.object.as_slice()),
        )
    }

    /// object⁻¹(o) in L, each link with both ends.
    #[inline]
    pub(crate) fn links_of_object(&self, o: Key<O>) -> Walk<'_, L, E, O> {
        let objects = &self.objects;
        let span = objects.links.span(o.pos());
        let event = End::column(objects.link_event.as_slice());
        Walk::new(span, objects.links.members(), event, End::fixed(o))
    }

    /// source⁻¹(o) in R.
    #[inline]
    pub(crate) fn relations_from(&self, o: Key<O>) -> Walk<'_, R, O, O> {
        let span = self.objects.out.span(o.pos());
        let target = End::column(self.relations.target.as_slice());
        Walk::new(span, None, End::fixed(o), target)
    }

    /// target⁻¹(o) in R.
    #[inline]
    pub(crate) fn relations_to(&self, o: Key<O>) -> Walk<'_, R, O, O> {
        let into = &self.objects.into;
        let source = End::column(self.objects.in_source.as_slice());
        Walk::new(into.span(o.pos()), into.members(), source, End::fixed(o))
    }

    /// Looks up a text in the shared dictionary of recorded qualifiers.
    pub(crate) fn qualifier(&self, name: &str) -> Option<Key<Q>> {
        let q = &self.qualifiers;
        q.name_index.find(&q.name, name).map(Key::at)
    }

    /// Reads the optional qualifier key without decoding the label.
    #[inline]
    pub(crate) fn link_qualifier_key(&self, l: Key<L>) -> Option<Key<Q>> {
        let q = self.links.qualifier.get(l.pos());
        (q != NONE).then(|| Key::at(q))
    }

    /// Reads the qualifier key of the recorded relation in either direction.
    #[inline]
    pub(crate) fn relation_qualifier_key(&self, r: Key<R>) -> Option<Key<Q>> {
        let q = self.relations.qualifier.get(r.pos());
        (q != NONE).then(|| Key::at(q))
    }

    /// Resolves the label of one link by its original occurrence key.
    #[inline]
    pub(crate) fn link_qualifier(&self, l: Key<L>) -> Option<&str> {
        self.link_qualifier_key(l)
            .map(|q| self.qualifiers.name.get(q.pos()))
    }

    /// Resolves a relation's label independently of traversal direction.
    #[inline]
    pub(crate) fn relation_qualifier(&self, r: Key<R>) -> Option<&str> {
        self.relation_qualifier_key(r)
            .map(|q| self.qualifiers.name.get(q.pos()))
    }

    // Fields.

    /// owner_E⁻¹(a), in declaration order.
    #[inline]
    pub(crate) fn event_fields_of(&self, a: Key<A>) -> Keys<'_, FE> {
        self.activities.fields.get(a.pos())
    }

    /// owner_O⁻¹(t), in declaration order.
    #[inline]
    pub(crate) fn object_fields_of(&self, t: Key<T>) -> Keys<'_, FO> {
        self.otypes.fields.get(t.pos())
    }

    /// Borrows a field name scoped to the declaring activity.
    #[inline]
    pub(crate) fn event_field_name(&self, f: Key<FE>) -> &str {
        self.event_fields.name.get(f.pos())
    }

    /// Borrows a field name scoped to the declaring object type.
    #[inline]
    pub(crate) fn object_field_name(&self, f: Key<FO>) -> &str {
        self.object_fields.name.get(f.pos())
    }

    /// Selects the typed value column for an event field.
    #[inline]
    pub(crate) fn event_field_type(&self, f: Key<FE>) -> DataType {
        self.event_fields.data_type(f.pos())
    }

    /// Selects the typed value column for an object history.
    #[inline]
    pub(crate) fn object_field_type(&self, f: Key<FO>) -> DataType {
        self.object_fields.data_type(f.pos())
    }

    // Values. The slot and time arithmetic lives here once; point reads
    // and iterators share it.

    /// The value of `f` for the event of rank `r` in f's activity.
    #[inline(always)]
    pub(crate) fn event_value(&self, f: Key<FE>, r: Rank<E>) -> Option<Value<'_>> {
        let slot = self.event_field_start.get(f.pos()) + r.get();
        self.event_values.get(self.event_field_type(f), slot)
    }

    /// Returns the last dated value at or before `time` for object rank `r`.
    ///
    /// Falls back to the last initial value, then to `None`. The field's
    /// shift translates the history index into its typed value column.
    #[inline(always)]
    pub(crate) fn object_value_at(&self, f: Key<FO>, r: Rank<O>, time: i64) -> Option<Value<'_>> {
        let (initial, dated) = self.history_span(f, r);
        let n = count_at_most(&self.histories.at.as_slice()[dated.clone()], time);
        let h = if n > 0 {
            dated.start + n - 1
        } else if !initial.is_empty() {
            initial.end - 1
        } else {
            return None;
        };
        let slot = (h as u32).wrapping_add(self.histories.shift.get(f.pos()));
        Some(self.histories.values.read(self.object_field_type(f), slot))
    }

    /// Every value of `f` for the object of rank `r`, initial ones first.
    #[inline(always)]
    pub(crate) fn history(&self, f: Key<FO>, r: Rank<O>) -> Entries<'_> {
        let hs = &self.histories;
        let (initial, dated) = self.history_span(f, r);
        Entries {
            values: &hs.values,
            data_type: self.object_field_type(f),
            shift: hs.shift.get(f.pos()),
            at: hs.at.as_slice(),
            next: initial.start,
            initial_end: initial.end,
            end: dated.end,
        }
    }

    /// Locates the initial and dated ranges for one object and field.
    ///
    /// A dense field uses the rank directly. A sparse field uses the count of
    /// set bits before this object, or returns two empty ranges when its bit
    /// is clear. The next pair's first boundary ends the dated range.
    #[inline(always)]
    fn history_span(&self, f: Key<FO>, r: Rank<O>) -> (Range<usize>, Range<usize>) {
        let h = &self.histories;
        let (r, words) = (r.get(), h.words.get(f.pos()));
        let k = if words == NONE {
            // Dense: a pair for every object.
            r as usize
        } else {
            // Sparse: a pair for every set bit; the rank of r's bit.
            let w = words as usize + (r / 64) as usize;
            let (word, bit) = (h.occupied.as_slice()[w], r % 64);
            if word >> bit & 1 == 0 {
                return (0..0, 0..0);
            }
            h.before.as_slice()[w] as usize + (word & ((1 << bit) - 1)).count_ones() as usize
        };
        let k = h.base.get(f.pos()) as usize + k;
        let b = &h.bounds.as_slice()[2 * k..2 * k + 3];
        (b[0] as usize..b[1] as usize, b[1] as usize..b[2] as usize)
    }
}

/// A sort that owns fields: A owns F_E, T owns F_O.
pub(crate) trait Owner: Sized {
    /// The corresponding declaration sort, either `FE` or `FO`.
    type Field;

    /// The field of this name declared on `owner`.
    fn field_named(store: &Snapshot, owner: Key<Self>, name: &str) -> Option<Key<Self::Field>>;

    /// The owner of `field`.
    fn owner(store: &Snapshot, field: Key<Self::Field>) -> Key<Self>;
}

impl Owner for A {
    type Field = FE;

    #[inline(always)]
    fn field_named(store: &Snapshot, a: Key<A>, name: &str) -> Option<Key<FE>> {
        // A type has few fields: a scan beats a hash table here.
        store
            .event_fields_of(a)
            .find(|&f| store.event_field_name(f) == name)
    }

    #[inline]
    fn owner(store: &Snapshot, f: Key<FE>) -> Key<A> {
        Key::at(store.event_fields.owner.get(f.pos()))
    }
}

impl Owner for T {
    type Field = FO;

    #[inline(always)]
    fn field_named(store: &Snapshot, t: Key<T>, name: &str) -> Option<Key<FO>> {
        store
            .object_fields_of(t)
            .find(|&f| store.object_field_name(f) == name)
    }

    #[inline]
    fn owner(store: &Snapshot, f: Key<FO>) -> Key<T> {
        Key::at(store.object_fields.owner.get(f.pos()))
    }
}

/// Traverses occurrences of `X` with endpoints of sorts `S` and `Tg`.
///
/// For forward traversal the cursor is the occurrence key. A reverse
/// walk reads the key from `occurrence` at that cursor. Each endpoint
/// can be fixed for the whole walk or drawn from a parallel column.
pub(crate) struct Walk<'a, X, S, Tg> {
    next: usize,
    end: usize,
    occurrence: Option<&'a [u32]>,
    source: End<'a, S>,
    target: End<'a, Tg>,
    sort: PhantomData<fn() -> X>,
}

impl<'a, X, S, Tg> Walk<'a, X, S, Tg> {
    /// Remaining occurrence keys in walk order, without reading either
    /// endpoint column. Useful when only the presence or label matters.
    #[inline]
    pub(crate) fn keys(self) -> Keys<'a, X> {
        Keys::new(self.next as u32..self.end as u32, self.occurrence)
    }

    /// Constructs a walk whose endpoint streams and occurrence permutation share one range.
    #[inline]
    fn new(
        span: Range<usize>,
        occurrence: Option<&'a [u32]>,
        source: End<'a, S>,
        target: End<'a, Tg>,
    ) -> Self {
        Self {
            next: span.start,
            end: span.end,
            occurrence,
            source,
            target,
            sort: PhantomData,
        }
    }
}

impl<X, S, Tg> Iterator for Walk<'_, X, S, Tg> {
    type Item = (Key<X>, Key<S>, Key<Tg>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.end {
            return None;
        }
        let i = self.next;
        self.next += 1;
        let x = match self.occurrence {
            None => i as u32,
            Some(occurrence) => occurrence[i],
        };
        Some((Key::at(x), self.source.at(i), self.target.at(i)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.end - self.next;
        (n, Some(n))
    }
}

impl<X, S, Tg> ExactSizeIterator for Walk<'_, X, S, Tg> {}

/// One end of the occurrences in a walk: fixed, or read from a column.
struct End<'a, X> {
    fixed: Key<X>,
    column: Option<&'a [u32]>,
}

impl<'a, X> End<'a, X> {
    /// Uses the queried record as the common endpoint of every edge in the fibre.
    #[inline]
    fn fixed(key: Key<X>) -> Self {
        Self {
            fixed: key,
            column: None,
        }
    }

    /// Reads the varying endpoint from a column aligned with traversal order.
    #[inline]
    fn column(column: &'a [u32]) -> Self {
        Self {
            fixed: Key::at(0),
            column: Some(column),
        }
    }

    /// Resolves an endpoint at a traversal position before any occurrence permutation.
    #[inline]
    fn at(&self, i: usize) -> Key<X> {
        match self.column {
            None => self.fixed,
            Some(column) => Key::at(column[i]),
        }
    }
}

/// The entries of one history in H, as [`History`](crate::History)
/// reads them: initial values first, then dated ones in time order.
pub(crate) struct Entries<'a> {
    values: &'a super::Values,
    data_type: DataType,
    /// Slot of entry h is `h + shift` (wrapping).
    shift: u32,
    at: &'a [i64],
    /// Positions in H: `next .. initial_end` are initial values.
    next: usize,
    initial_end: usize,
    end: usize,
}

impl<'a> Iterator for Entries<'a> {
    type Item = (EffectiveTime, Value<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.end {
            return None;
        }
        let h = self.next;
        self.next += 1;
        let time = if h < self.initial_end {
            EffectiveTime::Initial
        } else {
            EffectiveTime::At(Timestamp::from_unix_micros(self.at[h]))
        };
        let slot = (h as u32).wrapping_add(self.shift);
        Some((time, self.values.read(self.data_type, slot)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.end - self.next;
        (n, Some(n))
    }
}

impl ExactSizeIterator for Entries<'_> {}
