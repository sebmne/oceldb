//! Numeric IDs follow insertion order. Object 0 is the root of each graph.

use oceldb::{OCEL, OCELBuilder, Timestamp};

fn objects(n: usize) -> OCELBuilder {
    let mut builder = OCEL::builder();
    for i in 0..n {
        builder = builder.object(&i.to_string(), "node");
    }
    builder
}

pub fn isolated(n: usize) -> OCEL {
    objects(n).build().unwrap()
}

fn rooted(n: usize, parent: impl Fn(usize) -> usize) -> OCELBuilder {
    let mut builder = objects(n);
    for child in 1..n {
        builder = builder.relation(&parent(child).to_string(), &child.to_string(), None);
    }
    builder
}

pub fn chain(n: usize) -> OCEL {
    rooted(n, |i| i - 1).build().unwrap()
}

pub fn cycle(n: usize) -> OCEL {
    rooted(n, |i| i - 1)
        .relation(&(n - 1).to_string(), "0", None)
        .build()
        .unwrap()
}

pub fn star(n: usize) -> OCEL {
    rooted(n, |_| 0).build().unwrap()
}

pub fn binary_tree(n: usize) -> OCEL {
    rooted(n, |i| (i - 1) / 2).build().unwrap()
}

/// Each of the two hops has n occurrences with identical endpoints.
pub fn parallel(n: usize) -> OCEL {
    let mut builder = objects(3);
    for _ in 0..n {
        builder = builder.relation("0", "1", None).relation("1", "2", None);
    }
    builder.build().unwrap()
}

/// The n distinct middle objects all point to the same sink.
pub fn diamond(n: usize) -> OCEL {
    let mut builder = objects(n + 2);
    let sink = (n + 1).to_string();
    for i in 1..=n {
        let middle = i.to_string();
        builder = builder
            .relation("0", &middle, None)
            .relation(&middle, &sink, None);
    }
    builder.build().unwrap()
}

/// One sender and n messages, each with a different recipient.
pub fn mail(n: usize) -> OCEL {
    let mut builder = objects(n + 1);
    for i in 1..=n {
        let id = i.to_string();
        builder = builder
            .event(&id, "send", Timestamp::from_unix_micros(i as i64))
            .link(&id, "0", Some("FROM"))
            .link(&id, &id, Some("TO"));
    }
    builder.build().unwrap()
}
