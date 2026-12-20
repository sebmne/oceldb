# oceldb for Python

Read, traverse and export object-centric event logs (OCEL 2.0). The log is
stored as memory-mapped columns, so it can be larger than RAM.

```bash
pip install oceldb
```

These are bindings of the Rust crate [oceldb](https://crates.io/crates/oceldb)
with the same names.

> **Version 0.11 is a rewrite.** It shares no API with 0.10, which was built
> on Polars, and has no queries yet. Pin `oceldb<0.11` to stay on the old one.

```python
from oceldb import OCEL

ocel = OCEL.read("orders.json")       # JSON, XML, SQLite or XES
print(ocel)                           # its activities and object types
print(ocel.events())                  # a table of events

order = ocel.object("o1")             # None if there is no such object
for link in order.links():
    event = link.event()
    print(event.time(), event.activity().name())

order.history("status")               # [(None, 'open'), (datetime(...), 'paid')]
ocel.export("orders.sqlite")
```

Import options and a report of warnings come with an importer:

```python
loans, report = OCEL.importer().case_type("loan").import_("loans.xes")
for warning in report.warnings():
    print(warning.issue, warning.count, warning.examples)
```

The object-centric directly-follows graph shows which activities follow each
other for the objects of each type:

```python
from oceldb import DirectlyFollowsMiner

dfg = DirectlyFollowsMiner().mine(ocel)
print(dfg)                            # its edges, and how activities involve types
for edge in dfg.without_divergence().edges():
    print(edge.otype(), edge.source(), edge.target(), edge.count())
```

The Inductive Miner turns the graph into a process tree. Leave out rare
behaviour by filtering the graph first:

```python
from oceldb import InductiveMiner

tree = InductiveMiner().mine(dfg.without_rare_edges(0.2))
print(tree.notation())                # such as →(place, ×(pay, τ), ship)
```

In Jupyter, graphs and trees are drawn if [Graphviz](https://graphviz.org) is
installed, with their tables below. `to_dot()` returns the DOT text for other
tools.

## Differences from Rust

| Rust | Python |
| --- | --- |
| `Importer::import` | `import_`, as `import` is a keyword |
| `Option` | The value or `None` |
| `Timestamp` | `datetime` in UTC. A `datetime` without a time zone is rejected |
| `EffectiveTime::Initial` | `None` |
| `Duration` | `timedelta` |
| `ProcessTree::sequence([a, b])` and the like | A `list`, which raises `ValueError` for fewer than two children |
| `tree.kind()` with `Kind::Loop { body, redo }` and the like | `tree.kind()` as a `str`, such as `"loop"`, with `tree.children()` and `tree.leaf()` |
| `discovery::DirectlyFollowsMiner`, `discovery::InductiveMiner` and the models | `DirectlyFollowsMiner`, `InductiveMiner`, `DFG`, `Involvements`, `ProcessTree`, directly in `oceldb` |
| `DataType`, `Issue` | Their names as `str`, such as `"float"` |
| `Values` | A `dict` from field name to value |
| `Links`, `Relations`, `Fields`, `History` | A `list` |
| `FieldError` | `KeyError` |
| `ImportError::Rejected` | `RejectedError` with `issue` and `detail` |

`OCEL.builder()` is not available yet.

## Development

```bash
uv sync
uv run maturin develop
uv run pytest
```
