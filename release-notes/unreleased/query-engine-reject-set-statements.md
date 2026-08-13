# Release Notes: SQL statements (SET, PREPARE, ...) rejected on the query API

## Breaking Change

### What Changed
The admin query API (`POST /query` and the cluster-controller query RPC) now
rejects SQL statements such as `SET` and `PREPARE` with a Plan error
(HTTP 400). Previously, `SET datafusion.* = ...` was accepted.

### Why This Matters
Executing `SET` mutated the shared, node-wide DataFusion session state: an
option changed by one query silently applied to all subsequent queries on
that node. With the introduction of per-query options (query hints), this
loophole had to be closed.

### Impact on Users
- Workflows that tuned DataFusion options via `SET` over the query API must
  move those options to the `admin.query-engine.datafusion-options`
  configuration map, which applies them node-wide at startup.
- Plain queries (SELECT, EXPLAIN) are unaffected.
