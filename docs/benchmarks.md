# Query benchmarks

The [Criterion suite](../benches/query.rs) measures `collect()` on warm,
synthetic OCEL stores. It uses the public Rust API and generates all inputs
locally. Run these commands from the repository root.

The [query performance study](query-performance.md) compares the iterator
API with `collect()` and explains why we kept the general interpreter.

```sh
# Check every case once, as CI does on Linux.
cargo bench --locked --bench query -- --test

# Measure the full suite or filter by benchmark ID.
cargo bench --locked --bench query
cargo bench --locked --bench query -- reachable
cargo bench --locked --bench query -- 'query/ids/'
cargo bench --locked --bench query -- 'query/reachable/chain/10000$'
```

The standard sizes are 1,000, 10,000 and 100,000. The `ids` group
instead varies the list length on a fixed set of 50,000 objects. Set
`OCELDB_BENCH_LARGE=1` to add one million. The following command selects
just the largest cases. Allow additional time and temporary disk space
for building the stores.

```sh
OCELDB_BENCH_LARGE=1 cargo bench --locked --bench query -- '/1000000$'
```

## Compare two revisions

Save a named baseline before making a change, then run the same cases
against it in the same Cargo target directory. The two commands below
measure all three sizes of the chain with a single start.

```sh
cargo bench --locked --bench query -- 'query/reachable/chain/' --save-baseline before
# Apply the change, then compare.
cargo bench --locked --bench query -- 'query/reachable/chain/' --baseline before
```

Criterion stores local measurements under `target/criterion/` by default.
Keep the machine, power settings, Rust toolchain, features and input sizes
the same. Record the commit and `rustc -Vv` alongside any published results.
Check that a change persists across repeated runs before treating it as a
regression. CI checks the results without imposing a timing threshold.

## What a sample includes

Each selected case builds one [temporary store](../benches/common/synthetic.rs)
and a reusable traversal. An untimed execution checks the full sequence
of object IDs, including order and duplicates, and warms the mapped pages.
Each iteration then prepares the physical plan, executes the traversal,
materializes the Arrow batch and drops it. The store is released before
the next case. Import, store construction and query construction are
outside the measurement.

The default configuration requests 30 samples, a 500 ms warm-up and a
two-second measurement window per case. Criterion can extend the window
for slow inputs. Throughput uses the size parameter `n` below, except
for `scan/with_ids`, which counts the 1,000 requested IDs, and `ids`,
which counts candidate objects. Compare
it within one case as the input grows. Output row counts and the number
of edge visits can differ substantially between cases.

## Workloads

Each ID has the form `query/<case>/<n>`. The table gives the meaning of
`n` for each case. Single-source queries start at object `0`.

| Case | Meaning of n | What the query exercises |
| --- | --- | --- |
| `scan/with_ids` | Objects | Look up 1,000 evenly spaced IDs in reverse order and return them in scan order. |
| `ids/traversal` | IDs | Follow one step from every object in a chain and keep the last n targets. |
| `ids/relative` | IDs | Keep each object with a direct successor among the last n objects. |
| `ids/negation` | IDs | Exclude the last n objects from a full scan. |
| `ids/reachable` | IDs | Walk the chain from object 0 until the first excluded successor. |
| `traversal/isolated` | Objects | Scan all objects with no outgoing relations. |
| `traversal/star` | Objects | Visit all leaves directly from the centre. |
| `traversal/parallel` | Relations per hop | Follow two hops with n parallel edges each. The sole destination is object 2. |
| `traversal/diamond` | Middle objects | Follow n distinct branches that converge on one sink. |
| `traversal/mail` | Events | Follow qualified `FROM` and `TO` links to n distinct recipients. |
| `reachable/isolated_depth_{0,1,2}` | Objects | Compare an empty plan, one step and a search from all objects. Depth zero reports time only. |
| `reachable/chain` | Objects | Traverse the entire chain from one end. |
| `reachable/chain_all_starts` | Objects | Share results across all starts up to depth three. |
| `reachable/cycle` | Objects | Traverse a ring until the start is reported once, last. |
| `reachable/binary_tree` | Objects | Explore a growing breadth-first queue. |
| `reachable/star_depth_{1,2}` | Objects | Compare one step with expanding all leaves. |
| `reachable/parallel` | Relations per hop | Execute both parallel hops inside one repeated step at depth one. |
| `reachable/diamond` | Middle objects | Reach all branches and visit the shared sink once at depth two. |
