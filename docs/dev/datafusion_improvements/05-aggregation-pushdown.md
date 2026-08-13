# Phase 5: Partial aggregation and GROUP BY pushdown

## Design

The `PushScanFragment` rule now also matches chains topped by a partial
aggregation:

```
AggregateExec(mode=Partial) -> [FilterExec|ProjectionExec]* -> PartitionedExecutionPlan
```

The whole chain, aggregation included, becomes the fragment. The
coordinator plan keeps its `AggregateExec(mode=Final)` (or
`FinalPartitioned` behind a hash repartition, for GROUP BY) untouched above
the network boundary.

The correctness argument rests on a property of DataFusion's two-stage
aggregation: `mode=Partial` emits **partial accumulator states as ordinary
Arrow record batches** (`sum` → running sums, `avg` → sum+count columns,
per group), and the Final stage merges *any number* of partial-state
batches, regardless of how the input rows were split into streams. Pushing
the partial stage changes exactly that split — from "per coordinator
stream (concatenating several partitions)" to "per physical partition" —
which the Final merge is insensitive to. For your `sum(...) FROM
sys_vqueue_meta` style queries, each partition returns one row of states
instead of every table row.

The hash repartition between Partial and FinalPartitioned (GROUP BY case)
is also insensitive: states for the same group key hash to the same target
stream no matter which input stream carried them.

## Eligibility (`check_partial_aggregation`, in addition to phase 4 checks)

The partial-state-merge property above holds only when the aggregation's
result does not depend on the order or grouping of its input rows:

- `input_order_mode` must be `Linear` — `Sorted`/`PartiallySorted`
  executions exploit input orderings that per-partition execution does not
  reproduce. (Note: `AggregateExecNode` does not serialize the order mode;
  the scanner re-derives it from the decoded leaf, which advertises no
  orderings, yielding `Linear` — consistent by construction.)
- no group limit (`limit_options`) — produced by the `TopKAggregation`
  optimizer rule, whose early-termination reasoning may depend on input
  order,
- no grouping sets (plain, "single" group-by only),
- no DISTINCT aggregates, no order-sensitive aggregates
  (`array_agg(... ORDER BY)`),
- defensively: the node must not advertise an output ordering,
- group-by expressions, aggregate arguments, and `FILTER (WHERE ...)`
  clauses pass the same remote-safety checks as filter/projection
  expressions (volatility, dynamic filters, cast options, ...).

When the aggregation is rejected, the filter/projection chain *below* it is
still pushed independently (the coordinator-side aggregation consumes
fragment output, which equals its original input), and a query note
explains the aggregation bailout.

Aggregate functions are serialized by UDAF name and resolved from the
scanner's function registry; both sides register DataFusion's defaults plus
`datafusion_functions_json`, so `sum`/`count`/`min`/`max`/`avg` resolve
identically. The partial-state schema is derived by same-version
`state_fields()` code on both sides and guarded by the phase 4 output-schema
validation; any divergence degrades to fallback, not to wrong results.

## Assumptions corrected during implementation (flagged)

The phase 4 design assumed "SQL-planned casts use default `CastOptions`,
compare against `CastOptions::default()`". That was wrong in an interesting
way: DataFusion plans casts with its *own* default
(`datafusion::common::format::DEFAULT_CAST_OPTIONS`: `safe: false`,
duration formatting `Pretty`), which differs from arrow's
`CastOptions::default()` (`safe: true`). The eligibility check therefore
rejected every planner-generated cast (e.g. the implicit
`CAST(character_length(id) AS Float64)` inside `avg(length(id))`). The
check now compares against `DEFAULT_CAST_OPTIONS` — exactly what the
deserializer reconstructs — so planner-generated casts push down while
explicitly non-default casts still bail. No trade-off was involved; the
fix strictly improves precision of the check.

## Observable behavior notes

- Floating-point `sum`/`avg` may differ in the last ULP between pushed and
  non-pushed runs (accumulation grouping changes); integer aggregates are
  bit-identical.
- `count(*)` fragments ship one small state row per partition; the
  fallback path for `count(*)` relies on the pre-existing zero-column
  batch row-count handling of plain scans.

## Testing

`pushdown/tests.rs` additions, all against the two-partition mixed-mode
harness and asserting result equality with the non-pushdown run:

- `aggregation_pushdown`: `count(*)`, `min`, `max`, `avg(length(id))`
  (scalar function + implicit cast inside the aggregate argument) with a
  filter, pushed and executed by the fragment-capable scanner;
- `group_by_pushdown_with_fragment_executing_scanner` /
  `group_by_pushdown_falls_back_on_old_scanner`: GROUP BY with per-group
  counts on both scanner modes, including the per-partition fallback note;
- `distinct_aggregates_stay_correct`: DISTINCT queries remain correct with
  the hint regardless of the push decision.

Verified against a live server: `EXPLAIN SELECT /*+ enable pushdown */
sum(num_inbox), ... FROM sys_vqueue_meta` plans as
`Final -> CoalescePartitions -> PartitionedFragmentExec(pushed=[AggregateExec])`
with the partial sum states as the fragment output — the original
motivating query for this work.
