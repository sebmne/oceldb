//! Follow a route, for all starts together or for each one on its own.

use super::check::events_in_time;
use super::rows::Rows;
use crate::algebra::{Func, Interval, Key, Log, Ranks, Relation, Selection, Set};
use crate::engine::path::{End, Row};
use crate::engine::plan::{Move, Route};

/// The records that each row leads to.
type Reached = Relation<Row, Row>;

/// How the records at the current step of a route are held.
///
/// A set does not say which start led to a record, and ranks only keep the
/// best one. A route with conditions on records further out needs a
/// relation. The other two never meet such a condition.
trait Records: Selection<Row> {
    /// Only the records whose row passes a test. `outer` are the rows that
    /// the route started from.
    fn keep_rows(self, _outer: &Rows<'_>, _test: impl Fn(&Rows<'_>) -> Set<Row>) -> Self {
        unreachable!("{NEEDS_RELATION}")
    }

    /// The preimage within an interval that depends on the row of the start.
    fn preimage_within(
        &self,
        _f: &Func<Row, Row>,
        _interval: impl Fn(Key<Row>) -> Interval<Row>,
    ) -> Self {
        unreachable!("{NEEDS_RELATION}")
    }

    /// Follows a route that has to know which of these records it started
    /// from. It receives them as its outer rows.
    fn each(self, _outer: &Rows<'_>, _route: impl Fn(Reached, &Rows<'_>) -> Reached) -> Self {
        unreachable!("{NEEDS_RELATION}")
    }
}

const NEEDS_RELATION: &str = "an open route is followed for each start on its own";

impl Records for Ranks<Row> {}

impl Records for Set<Row> {
    fn each(self, _: &Rows<'_>, route: impl Fn(Reached, &Rows<'_>) -> Reached) -> Self {
        let all = Rows::All(self.whole());
        let starts = Relation::blocks(self.iter().map(|x| (x, x)));
        let ends = starts.map(|block| route(block, &all));
        let ends = ends.flat_map(|ends| ends.as_slice().to_vec());
        Self::of(self.whole(), ends.map(|(_, x)| x))
    }
}

impl Records for Reached {
    fn keep_rows(self, outer: &Rows<'_>, test: impl Fn(&Rows<'_>) -> Set<Row>) -> Self {
        let rows = Rows::Reached(self.as_slice(), outer);
        let (mut row, kept) = (rows.iter(), test(&rows));
        self.such_that(|_, _| row.next().is_some_and(|row| kept.contains(row)))
    }

    fn preimage_within(
        &self,
        f: &Func<Row, Row>,
        interval: impl Fn(Key<Row>) -> Interval<Row>,
    ) -> Self {
        self.preimage_within(f, interval)
    }

    fn each(self, outer: &Rows<'_>, route: impl Fn(Self, &Rows<'_>) -> Self) -> Self {
        let rows = Rows::Reached(self.as_slice(), outer);
        let starts = rows.iter().map(|row| (row, rows.record(0, row)));
        let start = |(row, end): (Key<Row>, _)| (self.as_slice()[row.index()].0, end);
        Relation::of(Relation::blocks(starts).flat_map(|block| {
            let ends = route(block, &rows);
            ends.as_slice()
                .iter()
                .copied()
                .map(start)
                .collect::<Vec<_>>()
        }))
    }
}

impl<'a> Route<'a> {
    /// `outer` are the rows that the route started from.
    fn follow<R: Records>(&self, starts: R, log: &'a Log, outer: &Rows<'_>) -> R {
        let steps = self.moves.iter();
        steps.fold(starts, |records, step| step.follow(records, log, outer))
    }

    /// All records of the kind that the route starts from.
    pub(super) fn starts(&self, log: &Log) -> Set<Row> {
        self.start.all(log).all()
    }

    /// The records that the route reaches from any start.
    pub(super) fn ends(&self, log: &'a Log) -> Set<Row> {
        self.follow(self.starts(log), log, &Rows::none())
    }

    /// The highest rank of the starts that lead to each record.
    pub(super) fn highest(&self, starts: Ranks<Row>, log: &'a Log) -> Ranks<Row> {
        self.follow(starts, log, &Rows::none())
    }

    /// The records that the route reaches from each row, in blocks. It
    /// starts at the record at this depth.
    ///
    /// A block is divided before a step that would make it too large.
    pub(super) fn follow_each(
        &self,
        rows: &Rows<'_>,
        depth: usize,
        log: &'a Log,
    ) -> impl Iterator<Item = Reached> {
        let starts = rows.iter().map(move |row| (row, rows.record(depth, row)));
        let mut blocks = Relation::blocks(starts);
        // Blocks on their way, each with the number of its next step.
        let mut waiting = Vec::new();
        std::iter::from_fn(move || {
            loop {
                let (at, mut block) = match waiting.pop() {
                    Some(next) => next,
                    None => (0, blocks.next()?),
                };
                let Some(step) = self.moves.get(at) else {
                    return Some(block);
                };
                let rest = step.cut(&mut block, log);
                waiting.extend(rest.map(|rest| (at, rest)));
                waiting.push((at + 1, step.follow(block, log, rows)));
            }
        })
    }
}

impl<'a> Move<'a> {
    /// `outer` are the rows that the route started from.
    fn follow<R: Records>(&self, records: R, log: &'a Log, outer: &Rows<'_>) -> R {
        match self {
            Move::Preimage(end) => function(log, *end).preimage(&records),
            Move::Image(end) => function(log, *end).image(&records),
            Move::Keep(check, _) if !check.is_open() => records.within(&check.known(log).yes),
            Move::Keep(check, _) => records.keep_rows(outer, |rows| check.on(rows, log).yes),
            Move::LinksInTime(bounds) => {
                let links = |row| log.event.interval(events_in_time(bounds, outer, row, log));
                records.preimage_within(log.object.cast(), |row| links(row).cast())
            }
            Move::Repeat(route, max) if !route.is_open() => {
                records.closure(*max, |records| route.follow(records, log, outer))
            }
            Move::Repeat(route, max) => {
                let step = |starts: Reached, rows: &Rows<'_>| route.follow(starts, log, rows);
                records.closure(*max, |records| records.each(outer, step))
            }
        }
    }

    /// Cuts off the last starts of a block if this step could make it too
    /// large.
    fn cut(&self, block: &mut Reached, log: &Log) -> Option<Reached> {
        let end = match self {
            Move::Preimage(end) => *end,
            Move::LinksInTime(_) => End::Object,
            // Each record can lead to every object.
            Move::Repeat(..) => return block.cut(|_| log.objects.len()),
            Move::Image(_) | Move::Keep(..) => return None,
        };
        let f = function(log, end);
        block.cut(|record| f.fibre(record).len())
    }
}

fn function(log: &Log, end: End) -> &Func<Row, Row> {
    match end {
        End::Event => log.event.cast(),
        End::Object => log.object.cast(),
        End::Source => log.source.cast(),
        End::Target => log.target.cast(),
    }
}
