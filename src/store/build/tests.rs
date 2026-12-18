//! Check that spilling preserves the store and validation results.
//!
//! Replay the same input under several memory budgets. Comparing every
//! file byte for byte catches changes to tie order and index layout even
//! when a few sample queries would return identical values.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::{DataType, EffectiveTime, OCEL, OCELBuilder, Timestamp, Value};

/// Advances a deterministic sequence so each build receives the same rows.
fn rng(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}

/// A log with every kind of row, given in a shuffled order, with ties in
/// time and duplicate links, so that sort stability matters.
fn sample(b: OCELBuilder, n: u64) -> OCELBuilder {
    let mut s = 42u64;
    let mut b = b
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "note", DataType::String)
        .event_field("ship", "kg", DataType::Integer)
        .object_field("order", "status", DataType::String)
        .object_field("order", "rare", DataType::Integer)
        .object_field("item", "price", DataType::Float)
        .object_field("item", "late", DataType::Time);
    let objects = n / 4;
    for i in 0..objects {
        let otype = if rng(&mut s).is_multiple_of(3) {
            "order"
        } else {
            "item"
        };
        b = b.object(&format!("o{i}"), otype);
    }
    for i in 0..n {
        let activity = ["pay", "ship", "pick"][(rng(&mut s) % 3) as usize];
        let t = Timestamp::from_unix_micros((rng(&mut s) % 50) as i64);
        b = b.event(&format!("e{i}"), activity, t);
        if activity == "pay" && i % 2 == 0 {
            b = b
                .event_value(&format!("e{i}"), "amount", Value::Float(i as f64 / 3.0))
                .event_value(
                    &format!("e{i}"),
                    "note",
                    Value::String(&format!("note {i} ✓")),
                );
        }
        if activity == "ship" {
            b = b.event_value(&format!("e{i}"), "kg", Value::Integer(i as i64));
        }
    }
    for _ in 0..3 * n {
        let (e, o) = (rng(&mut s) % n, rng(&mut s) % objects);
        let q = ["item", "order", "x"]
            .get((rng(&mut s) % 4) as usize)
            .copied();
        b = b.link(&format!("e{e}"), &format!("o{o}"), q);
    }
    for _ in 0..n / 2 {
        let (a, c) = (rng(&mut s) % objects, rng(&mut s) % objects);
        let q = ["contains", "x", "next"]
            .get((rng(&mut s) % 4) as usize)
            .copied();
        b = b.relation(&format!("o{a}"), &format!("o{c}"), q);
    }
    b
}

/// Values need the right field for the object's type: add them after
/// building once, from the types the store gives.
fn with_values(b: OCELBuilder, types: &[(String, String)]) -> OCELBuilder {
    let mut s = 7u64;
    let mut b = b;
    for (id, otype) in types {
        let k = rng(&mut s) % 4;
        for j in 0..k {
            let t: EffectiveTime = if j == 0 && rng(&mut s).is_multiple_of(2) {
                EffectiveTime::Initial
            } else {
                Timestamp::from_unix_micros((rng(&mut s) % 10) as i64).into()
            };
            b = if otype == "order" {
                b.object_value(id, "status", t, Value::String(&format!("s{j}")))
            } else {
                b.object_value(id, "price", t, Value::Float(j as f64))
            };
        }
        if otype == "order" && rng(&mut s).is_multiple_of(20) {
            b = b.object_value(id, "rare", EffectiveTime::Initial, Value::Integer(1));
        }
    }
    b
}

/// Collects the store's bytes by relative path, independent of directory iteration order.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_owned()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let name = p.strip_prefix(dir).unwrap().display().to_string();
                out.insert(name, fs::read(&p).unwrap());
            }
        }
    }
    out
}

#[test]
fn a_tiny_memory_limit_gives_the_same_store() {
    let n = 400;
    let types: Vec<(String, String)> = {
        let ocel = sample(OCEL::builder(), n).build().unwrap();
        ocel.objects()
            .map(|o| (o.id().to_owned(), o.otype().name().to_owned()))
            .collect()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut stores = vec![];
    // In memory; small runs merged in one pass; one row per run, fan-in 2.
    for (k, memory) in [(0, 1 << 30), (1, 64 << 10), (2, 64)].into_iter() {
        let path = dir.path().join(format!("log{k}"));
        let b = with_values(sample(OCEL::builder().set_memory(memory), n), &types);
        drop(b.write(&path).unwrap());
        stores.push(files(&path));
    }
    assert!(stores[0].len() > 30);
    for (k, store) in stores.iter().enumerate().skip(1) {
        assert_eq!(
            store.keys().collect::<Vec<_>>(),
            stores[0].keys().collect::<Vec<_>>()
        );
        for (name, bytes) in store {
            assert!(bytes == &stores[0][name], "store {k}: {name} differs");
        }
    }
}

#[test]
fn errors_are_found_with_spilled_rows_too() {
    use crate::BuildError;
    for memory in [1 << 30, 64] {
        let b = sample(OCEL::builder().set_memory(memory), 100);
        let r = b.link("e1", "ghost", None).build();
        assert!(matches!(r, Err(BuildError::UnknownId(id)) if id == "ghost"));
        let b = sample(OCEL::builder().set_memory(memory), 100);
        let r = b.object("o3", "item").build();
        assert!(matches!(r, Err(BuildError::DuplicateId(id)) if id == "o3"));
        let b = sample(OCEL::builder().set_memory(memory), 100);
        let r = b
            .event("dup", "ship", Timestamp::from_unix_micros(1))
            .event_value("dup", "kg", Value::Integer(1))
            .event_value("dup", "kg", Value::Integer(2))
            .build();
        assert!(matches!(r, Err(BuildError::DuplicateValue(e, f)) if e == "dup" && f == "kg"));
    }
}
