# Phase 4: Scan fragment pushdown for predicates and projections

## Design

A **scan fragment** is a `[FilterExec|ProjectionExec]+` chain sitting
directly on top of a `PartitionedExecutionPlan`. When the query opted in
(phase 2), the `PushScanFragment` physical optimizer rule
(`crates/storage-query-datafusion/src/pushdown/rule.rs`) replaces such
chains with a `PartitionedFragmentExec` that executes the chain wherever the
partition's rows are produced:

- **remote partition, fragment-capable scanner**: the fragment travels in
  the open request (phase 3 protocol); the scanner decodes, validates,
  executes it over its local scan, and streams fragment-output batches.
- **remote partition, old/incapable scanner**: the scanner serves a plain
  scan (`fragment_applied = false`); the coordinator executes the *same*
  fragment plan over the returned rows.
- **local partition**: the coordinator executes the fragment over the local
  scan stream — the same code path as the fallback, so the fallback is
  exercised on every query with local partitions, not just in
  mixed-version clusters.

Everything above `PartitionedFragmentExec` only ever sees batches in the
fragment's output schema; where the fragment ran is unobservable to the
rest of the plan (see the invariants in [README.md](README.md)).

### Fragment representation

The fragment plan is serialized with `datafusion-proto`
(`physical_plan_to_bytes_with_extension_codec`). The scan is represented by
the custom `FragmentLeafExec` placeholder (only raw table columns; all
computation lives above it), encoded via the `FragmentCodec`
`PhysicalExtensionCodec` as its Arrow IPC schema
(`pushdown/fragment.rs`). To execute, `bind_fragment_leaf` swaps the
placeholder for a stream-backed leaf. The scan-level pushed predicate and
per-scan limit keep travelling in the open request exactly as for plain
scans (best-effort remote filtering + storage narrowing, e.g. point-read
key sets).

### Eligibility (rule bails out with a query note)

- chain operators: only `FilterExec` / `ProjectionExec` (a
  `RepartitionExec` between scan and filter breaks the chain — acceptable
  because real deployments have ≥ `target_partitions` Restate partitions,
  so DataFusion does not insert one; supporting it is possible future work
  since row-wise operators commute with repartitioning);
- no volatile expressions (`is_volatile`, catches `random()` etc.;
  `now()` is const-folded to a literal before this point);
- no `DynamicFilterPhysicalExpr` inside chain expressions (their mid-query
  refresh protocol only covers the scan-level predicate). Note the rule
  runs after DataFusion's post-optimization `FilterPushdown`, so
  TopK/join-produced dynamic filters at *scan level* keep working — they
  are below the fragment leaf;
- no `UnKnownColumn` (serializes but panics at evaluation);
- no `CastExpr` with non-default `CastOptions` (serialization drops the
  options, silently changing null-on-failure semantics);
- fragment serialization itself must succeed (catches exotic expressions).

### Scanner-side validation (`decode_fragment`, `scanner_task.rs`)

1. fragment format version must match `FRAGMENT_FORMAT_VERSION` exactly
   (bump on every DataFusion upgrade!),
2. the decoded plan's output schema must equal the schema the coordinator
   declared,
3. the leaf's schema must equal the raw scan stream's schema (checked in
   `bind_fragment_leaf`).

Any failure (or a decode/execute error) degrades to a plain scan with
`fragment_applied = false` — schema divergence is a performance event, not
a correctness event. The coordinator additionally validates the first
batch of every fragment-executing remote stream against the fragment
output schema (`drive_scanner`).

## Assumptions

- Partial-state/aggregate concerns do not apply yet (phase 5); filters and
  projections are row-wise, so per-stream row order and multiset semantics
  are preserved on both paths, making the replaced chain top's
  `PlanProperties` (partitioning, orderings) carry over verbatim.
- The rule is appended after `SanityCheckPlan`, so nothing re-validates
  the rewrite; the property-carry-over above is what keeps this sound.
- `RemoteScannerService::open` returns `Box<dyn OpenedScanner>` so tests
  can substitute in-memory scanners; the network implementation
  (`RemoteScanner`) is unchanged in behavior.

## Implementation

- `pushdown/fragment.rs`: `FRAGMENT_FORMAT_VERSION`, `FragmentLeafExec`,
  `StreamLeafExec`, `bind_fragment_leaf`, `FragmentCodec`,
  `encode_fragment`/`decode_fragment`.
- `pushdown/exec.rs`: `PartitionedFragmentExec` (per-partition routing,
  remote open with fragment, coordinator-side fallback, per-partition
  fallback query notes).
- `pushdown/rule.rs`: `PushScanFragment` (chain detection, eligibility,
  rewrite; registered in `context.rs`).
- `scanner_task.rs`: fragment decode/bind/execute over the raw scan, with
  fallback to a fresh plain scan on any error.
- `remote_query_scanner_client.rs`: `OpenedScanner` abstraction,
  `opened_scanner_stream`/`drive_scanner` helpers.

## Testing

`pushdown/tests.rs` runs real SQL against a two-partition engine
(`MockQueryEngine::create_distributed`) whose second partition is "remote",
served by `LoopbackSvc` (`mocks.rs`) — an in-memory scanner service that
exercises the real fragment decode/bind/execute path and real Arrow IPC
batch encoding, in two modes: `ExecutesFragments` (new scanner) and
`OldIgnoresFragments` (pre-v1.8 scanner). Tests assert result equality
with the non-pushdown run plus the expected query notes:

- filter + computed projection (scalar function, cast, arithmetic) pushed
  and executed remotely (`pushdown_with_fragment_executing_scanner`),
- per-partition fallback with an old scanner
  (`pushdown_falls_back_on_old_scanner`),
- volatile expressions rejected with a note, query unaffected
  (`volatile_expressions_are_not_pushed_down`).

Verified manually against a live server: `EXPLAIN SELECT /*+ enable
pushdown */ ...` shows `PartitionedFragmentExec: ... pushed=[ProjectionExec,
FilterExec, FragmentLeafExec]`, notes appear in the JSON body and the
`x-restate-query-notes` header, and hint-free queries are byte-identical to
before.
