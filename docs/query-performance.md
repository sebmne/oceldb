# Query execution costs

**Decision.** Keep one general interpreter for now. Specializing the inner
step of `reachable()` saved about 1.3 ms on a chain of 100,000 objects.
On Enron, the gain varied between runs. Maintaining a second execution
path would require keeping both implementations consistent across filters,
bindings, cycles and batch boundaries. We have no recurring workload yet
where those savings justify the extra code.

## Where the time goes

The [planner](../src/engine/query/planner/mod.rs) validates the traversal and
resolves names once per execution. Preparing and dropping a plan took
0.20–0.36 µs per call across these cases. Caching plans would save little
on these millisecond-scale traversals.

The [cursor](../src/engine/query/execute/cursor.rs) interprets instructions,
writes records into role slots and keeps unfinished edge iterators on a
stack. During [breadth-first search](../src/engine/query/execute/reach.rs),
the cursor also runs the repeated path. Each time that path yields a
destination, the search checks whether to emit or expand it. These
transitions can occur many times for a single output row.

On the chain, replacing Arrow output with a checksum still left a gap
of 1.83 ms between the query and the iterator. On Enron at depth three,
the gap was 6.50 ms. Arrow contributes to total runtime, but most of the
gap persisted without it.

## Measurements

Median elapsed time in milliseconds. The iterator column uses a hand-written
loop over the public API. Both the iterator and the query materialized
`id` and `otype` as Arrow large strings. The last column changes only
the execution of the repeated step inside `reachable()`.

| Workload | Rows | Iterator | Query | Specialized step |
| --- | ---: | ---: | ---: | ---: |
| Chain | 99,999 | 0.83 | 3.34 | 2.02 |
| Binary tree | 99,999 | 1.03 | 3.24 | 1.98 |
| Cycle | 100,000 | 0.84 | 3.46 | 2.01 |
| Synthetic mail | 100,000 | 1.08 | 3.37 | — |
| Enron, one step | 539 | 0.19 | 0.50 | — |
| Enron, up to three steps | 16,292 | 10.85 | 17.51 | 15.51 |
| Enron, all recipients starting at events | 25,209 | 9.58 | 21.14 | — |

The [synthetic graphs](../benches/common/synthetic.rs) had 100,000
objects each. The search started at object `0` and followed outgoing
relations until exhaustion. The cycle returned the start last. Synthetic
mail used 100,000 messages from one sender to distinct recipients.

The Enron OCEL had 517,891 events, 316,848 objects and 1,765,575 links.
One mail step follows `FROM` backwards to events and `TO` forwards to
recipients. Single-source queries started at the object with the most
`FROM` links. The final query started at events with at least one
`FROM` link and returned distinct `TO` objects.

### What the prototypes changed

The specialized step used resumable store iterators for outgoing object
relations and qualified object–event–object paths. It retained the search
queue, adaptive membership sets, projections and batch handling. Across
two runs, elapsed time fell by 36–44% on the three synthetic graphs and
11–25% on Enron at depth three. Queries outside these patterns saw no
consistent benefit. All 107 existing query integration tests passed with
this prototype.

A separate experiment replaced the outer search with a direct queue loop.
On the chain this took 2.43 ms while the cursor still interpreted the
inner step. Using typed store iterators for that step reduced the time
to 1.11 ms with the adaptive membership set and Arrow writer still active.
This loop handled only the measured paths and `collect()`. It also changed
how records reached the writer, so the timings cannot isolate the cost of
individual instructions.

### Method and limits

These are historical measurements from a local experiment based on
`eae32db` with working-tree changes, Rust 1.99.0 on Apple Silicon, release
mode and default features disabled. Stores were warm. Import, index
construction and building the logical traversal were outside the timer.
Each run used three warm-ups and 31 timed iterations per case, rotating
the variants. The table reports the second run, which reversed the order
of the baseline and specialized builds. We compared the full ordered
output of materialized variants. Checksum runs compared the row count and
sum of internal object indices.

The [Criterion suite](benchmarks.md) covers the synthetic query workloads.
The local prototypes, checksum runs and Enron data are outside that suite.
Use these numbers to guide investigation, not as CI thresholds.

## When to revisit

Start with an application where repeated traversal accounts for a
meaningful share of end-to-end time. Measure latency and peak memory
on representative data. If simple paths dominate, first evaluate fusing
adjacent `Incident` and `Follow` instructions when the intermediate edge
is unobserved. Keep the general cursor available for other plans.

Check output order, parallel edges, cycles returning to the start, retained
bindings and early termination in cardinality filters. Compare `collect()`
with concatenated `batches()` across a batch boundary. A change in the
starting record can preserve the set of endpoints while changing their
order.
