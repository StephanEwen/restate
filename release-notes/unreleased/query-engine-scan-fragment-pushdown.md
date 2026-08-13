# Release Notes: Scan fragment pushdown for distributed SQL queries

## New Feature

### What Changed
The query engine can now push filters, (computed) projections, and partial
aggregations — plain aggregates and GROUP BY — down to the nodes hosting
the partition data ("scan fragment pushdown"), instead of streaming all raw
rows to the node executing the query. The feature is opt-in per query via
the `/*+ enable pushdown */` hint placed right after SELECT, or node-wide
via `restate.pushdown_enabled = "true"` in
`admin.query-engine.datafusion-options`. Informational notes in the query
response (`notes` key in JSON responses, `x-restate-query-notes` header)
report whether pushdown was used and why it was skipped.

### Why This Matters
Filtered rows and aggregated data no longer cross the network: only the
fragment output (e.g. partial aggregate states — a handful of values per
partition for queries like `SELECT sum(...) FROM sys_vqueue_meta`) travels
to the coordinator. On clusters with many partitions this substantially
reduces query network traffic and coordinator load.

### Impact on Users
- Fully backwards compatible: without the hint (or config), queries behave
  exactly as before.
- Mixed-version clusters degrade gracefully: scanners that do not support
  fragments serve plain scans and the coordinator executes the fragment
  itself, per partition. Results are identical either way.
- Volatile expressions (e.g. `random()`), dynamic filters, and non-default
  cast semantics are never pushed down. Aggregations are only pushed when
  their partial states merge independently of row grouping: DISTINCT and
  order-sensitive aggregates, grouping sets, and group limits stay on the
  coordinator (a query note explains each decision).
- Floating-point aggregates (`sum`/`avg` over doubles) may differ in the
  last bits between pushed and non-pushed execution, since accumulation
  order changes; integer results are bit-identical.
