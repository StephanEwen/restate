# Release Notes: SQL statements (SET, PREPARE, ...) rejected on the query API

## Breaking Change

### What Changed
The admin query API (`POST /query` and the cluster-controller query RPC) now
rejects SQL statements — `SET`, `RESET`, `PREPARE`, `EXECUTE`, `DEALLOCATE` —
with a Plan error (HTTP 400).

Previously these statements were accepted **and functional**, always with
node-wide effect on the node serving the request:

- `SET x = y` / `RESET x` wrote directly into the shared DataFusion session
  config; the changed option was *used* by every subsequent query on that
  node (each query plans on a clone of the shared state) until restart. It
  was not merely stored and ignored.
- `PREPARE name AS ...` optimized and stored the plan in the same shared
  state; `EXECUTE name(...)` (with literal parameters) ran it and
  `DEALLOCATE` removed it. Prepared statements therefore worked, but only
  when `EXECUTE` reached the same node as `PREPARE`, and the name space was
  shared across all API clients of that node (`PREPARE` under an existing
  name failed with "already exists").

### Why This Matters
Every one of these statements mutated shared, node-wide session state: one
client's `SET` silently changed the planning and execution of all other
clients' queries on that node. With the introduction of per-query options
(query hints), this loophole had to be closed.

### Impact on Users
- Workflows that tuned DataFusion options via `SET` over the query API must
  move those options to the `admin.query-engine.datafusion-options`
  configuration map, which applies them node-wide at startup.
- Prepared-statement workflows (`PREPARE`/`EXECUTE`) must inline the query
  text instead. Given the same-node and shared-namespace constraints above,
  such workflows were fragile against any multi-node or multi-client setup.
- Plain queries (SELECT, EXPLAIN) are unaffected.
