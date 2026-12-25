//! Compares the engine with a much simpler one on random paths.
//!
//! The engine picks one of many ways for each path. All of them have to lead
//! to the same records.

mod naive;
mod random;

use super::view::View;
use super::{Set, Sublog, answer, find};
use crate::expr::language::{Kind, Path};
use crate::store::Store;
use random::Random;

/// How many logs there are, and how many paths for each.
const LOGS: u64 = 100;
const PATHS: usize = 40;

#[test]
fn random_paths_lead_to_the_records_of_their_definition() {
    each_path(false, |path, store, _| {
        let Ok(answer) = answer(path, store) else {
            return None;
        };
        let mut columns = Vec::new();
        for (i, part) in answer.parts.iter().enumerate() {
            columns.push(answer.records(i).to_vec());
            if part.kind == Kind::Pair {
                let [_, _, (_, targets)] = answer.pairs(i);
                columns.push(targets);
            }
        }
        let row = |i: usize| columns.iter().map(|column| column[i]).collect();
        let mut found: Vec<Vec<u32>> = (0..columns[0].len()).map(row).collect();
        found.sort_unstable();
        Some((found, naive::rows(path, View { store, left: None })))
    });
}

#[test]
fn random_paths_only_use_the_part_of_a_log_that_is_left() {
    each_path(true, |path, store, r| {
        let mut some = |size: usize| Set::such_that(size, |_| r.below(4) > 0);
        let (events, objects) = (some(store.events.id.len()), some(store.objects.id.len()));
        let part = Sublog::whole(store)
            .within(Kind::Event, &events, store)
            .within(Kind::Object, &objects, store);
        let found = find(path, store, &part).ok()?;
        let left = Some(&part);
        Some((
            found.iter().map(|x| vec![x]).collect(),
            naive::rows(path, View { store, left }),
        ))
    });
}

/// Compares two answers for many paths, unless a path does not fit its log.
fn each_path(
    is_part: bool,
    answers: impl Fn(&Path, &Store, &mut Random) -> Option<(Vec<Vec<u32>>, Vec<Vec<u32>>)>,
) {
    let (mut answered, mut with_rows) = (0, 0);
    for round in 0..LOGS {
        let r = &mut Random::new(round);
        let ocel = random::log(r);
        for i in 0..PATHS {
            let kinds: &[Kind] = match is_part {
                true => &[Kind::Event, Kind::Object],
                false => &[
                    Kind::Event,
                    Kind::Object,
                    Kind::Object,
                    Kind::Link,
                    Kind::Relation,
                ],
            };
            let start = r.pick(kinds);
            let path = random::path(r, start, &Vec::new(), 3, !is_part);
            let Some((found, expected)) = answers(&path, &ocel.store, r) else {
                continue;
            };
            assert_eq!(found, expected, "log {round}, path {i}: {path:?}");
            answered += 1;
            with_rows += usize::from(!found.is_empty());
        }
    }
    let all = LOGS as usize * PATHS;
    assert!(
        answered > all / 2 && with_rows > all / 4,
        "{answered} answered, {with_rows} with rows"
    );
}
