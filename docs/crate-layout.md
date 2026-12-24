# Separating the OCEL engine from process mining

**Decision accepted.** Split the Rust library into three crates after
the [query engine rebuild](roadmap.md) is complete. Keep the existing
Python package in the same Cargo workspace. This document describes the
target layout.

## Crate responsibilities

```text
oceldb/
├── Cargo.toml
├── src/lib.rs                  Public Rust facade
├── crates/
│   ├── oceldb-core/src/
│   │   ├── ocel.rs
│   │   ├── builder.rs
│   │   ├── api/
│   │   ├── algebra/
│   │   ├── store/
│   │   ├── query/
│   │   ├── filter/
│   │   ├── io/
│   │   └── display/
│   └── oceldb-mining/src/
│       ├── discovery/
│       ├── models/
│       ├── conformance/        When implemented
│       └── visualization/
└── python/                     Existing oceldb-python bindings
```

**`oceldb-core`** owns the OCEL, its record handles, storage, import and
export, and the operations defined by the [object-centric algebra](algebra.md).
Query and Filter stay together with the algebra so they can share internal
representations and evolve with the store. Formatting OCEL records belongs
here too.

**`oceldb-mining`** depends only on the public API of `oceldb-core` for
access to an OCEL. It owns discovery algorithms, process models, their
visualizations and future conformance checking. The directly-follows
miner, the DFG, its filters, table display and DOT output move together.
For example, selecting events to build a sublog belongs in core. Removing
rare edges from a discovered DFG belongs in mining.

**`oceldb`** remains the package applications and `oceldb-python` depend
on. It re-exports core and exposes `discovery` and `models` from mining.
Mining depends directly on core to avoid a dependency cycle through
the facade. Users keep their existing imports.

```rust
use oceldb::OCEL;
use oceldb::discovery::DirectlyFollowsMiner;
use oceldb::models::DFG;
```

The proposed default is to enable a `mining` feature on the facade to
preserve these imports. Keep `json`, `xml` and `sqlite` independently
selectable and forward them to core. Mining itself should work with a
native store and no exchange formats enabled.

## The boundary in practice

The DFG miner currently reads `Snapshot`, typed store keys and link
fibres directly. Move it onto the public iterators first. For example,
`object.links()` supplies links in event order, so the miner can count
each event once by skipping adjacent repetitions of the same event.
Parallel links remain distinct in the core API.

Add `Activity::index()` and `OType::index()` alongside `Event::index()`
and `Object::index()`. Each index is the zero-based position in the
corresponding OCEL iterator, valid within that OCEL and its clones.
Miners can use compact local keys for counting. The resulting DFG owns
its names and can outlive the OCEL. Keep `Snapshot`, `Key`, `Span` and
the algebra implementation private.

### Feasibility check

An isolated prototype compared the existing miner with two implementations
in a separate crate. Both passed the 11 discovery tests and produced the
same edge and pair statistics on both workloads.

| Workload | Direct store access | Public handles | Public handles with declaration indices |
| --- | ---: | ---: | ---: |
| Enron, 517,891 events and 71 DFG edges | 46.99 ms | 44.79 ms | 44.28 ms |
| Synthetic, 100,000 events and 87,796 DFG edges | 8.34 ms | 9.42 ms | 8.29 ms |

Times are medians of 12 interleaved release runs per implementation on
an open OCEL. The synthetic OCEL had 10,000 objects, 300 activities and
20 object types. Its median peak process memory over seven separate runs
was 31.22, 34.33 and 31.31 MiB respectively. The indexed version kept
both costs close to direct store access in these two cases. Repeat the
comparison after the engine rebuild.

## Migration order

1. Add the declaration indices and test their ordering and scope. Rewrite
   the miner against public handles while it still lives in the original
   crate. Check results, runtime and peak memory against the existing miner.
2. Move the engine into `oceldb-core` and re-export it from the root crate.
   Keep the public API tests on the facade so they catch import changes.
3. Extract `oceldb-mining`. Keep model formatting with the models and
   resolve the shared table formatter without exposing store internals.
4. Verify the default and core-only builds, format features, Rust examples
   and Python bindings. Update CI and the [release process](../RELEASING.md)
   to package and publish core, mining and the facade in dependency order.
