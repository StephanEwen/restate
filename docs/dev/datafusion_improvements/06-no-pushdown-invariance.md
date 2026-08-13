# Verification: queries that don't enable pushdown are unaffected

This document reviews every code path a query takes when it does **not**
enable pushdown (no `/*+ enable pushdown */` hint and no
`restate.pushdown_enabled` configuration) and explains how each is ensured
to behave as before the fragment-pushdown changes. It also lists the few
deliberate or benign observable differences.

## The claim

For a query without the hint (and without the config option), the executed
physical plan, the remote-scanner wire traffic, the scanner-side execution,
and the response bytes are the same as before this series of changes — with
the explicitly listed exceptions at the end.

## 1. Coordinator: planning path

`QueryContext::execute` (`crates/storage-query-datafusion/src/context.rs`)
was restructured from the `execute_logical_plan`/`DataFrame` style to
explicit calls, but the sequence is operation-for-operation equivalent for
plain queries:

| step | before | after |
|---|---|---|
| state snapshot | `ctx.state()` (clone + `mark_start_execution`, DataFusion `context/mod.rs`) | same call, context.rs:681 |
| parse | `state.sql_to_statement(sql, PostgreSQL)` | unchanged, context.rs:682 |
| hint scan | — (sqlparser already parsed `/*+ */` into the AST; DataFusion discarded it) | reads the already-parsed hints; **no hint → no config mutation, no notes** (context.rs:684–707) |
| re-mark | — | `state.mark_start_execution()` (context.rs:709) re-snapshots `ExecutionProps`; same per-query wall-clock semantics for `now()` as the old path (which took a *second* marked clone inside `execute_logical_plan` → `DataFrame::new(self.state(), plan)`) |
| logical plan | `state.statement_to_plan(statement)` | unchanged, context.rs:711 |
| verify | `sql_options.verify_plan(&plan)` | unchanged call; options now also reject statements (see exceptions) |
| physical plan | `DataFrame::create_physical_plan()` = `session_state.create_physical_plan(&plan)` | direct `state.create_physical_plan(&plan)`, context.rs:715 |
| task context | `df.task_ctx()` = `TaskContext::from(session_state)` | direct `TaskContext::from(&state)`, context.rs:714 |
| execute | `execute_stream(plan, task_ctx)` | unchanged, context.rs:721 |

The old path actually used **two** independently-taken state clones (one
for logical planning, a fresh one inside `execute_logical_plan` for
physical planning), between which a concurrent `SET` could leak in. The new
single-clone path removes that window; for plain queries the observable
behavior is the same.

The per-query state clone carries two additions over `main`:

- the `RestateQueryOptions` config extension
  (`query_options.rs`), defaulting to `pushdown_enabled: false`
  (`#[derive(Default)]` on a `bool`, query_options.rs:27–33);
- the `PushScanFragment` physical optimizer rule, appended **after** all
  default rules (context.rs:643).

Both are inert without opt-in, as shown next.

## 2. Coordinator: the optimizer rule is a guarded no-op

`PushScanFragment::optimize` (`pushdown/rule.rs:52–67`) checks
`options.pushdown_enabled` **before doing anything**: when `false` (or when
the extension is absent) it returns the input `Arc` unchanged — no
`transform_down` traversal, no plan-node inspection, no notes. The plan
object that reaches `execute_stream` is bit-for-bit the plan the default
rules produced.

Consequently `PartitionedFragmentExec` cannot appear in a hint-free plan;
scans stay `PartitionedExecutionPlan`, whose implementation is unchanged
(phase 4 only added `pub(crate)` read accessors, `table_providers.rs`).

## 3. Wire protocol: identical bytes

Plain scans build the open request with `fragment: None`
(`remote_query_scanner_client.rs:234`). bilrost omits `None` optional
fields from the encoding, so the request is **byte-identical** to the
pre-v1.8 encoding — asserted directly by
`old_coordinator_to_new_scanner_has_no_fragment`
(`crates/types/src/net/remote_query_scanner.rs`), which compares the new
encoding (fragment-free) against the encoding of a replica of the v1.7
message struct.

The reply is the pre-existing `RemoteQueryScannerOpened::Success` variant:
the server only uses `FragmentSuccess` when the request carried a fragment
(`remote_query_scanner_server.rs:151–158`). `Next`/`Close` messages are
untouched.

## 4. Scanner side: plain scans take the old code path

`ScannerTask::spawn` (`scanner_task.rs:120–135`) matches on
`request.fragment`: `None` → `raw_scan()?`, which is the same
`scanner.scan_partition(...)` call (projection schema, decoded predicate,
dynamic-filter wrapper, batch size, limit) as before the change; the
fragment machinery (`decode_fragment`, `bind_fragment_leaf`) is never
invoked. The batch-serving loop (`run()`) is unchanged.

On the coordinator, the plain-scan stream driver
(`remote_scan_as_datafusion_stream`, including the dynamic-predicate
refresh protocol) is unchanged; the new `opened_scanner_stream` /
`drive_scanner` helpers are only called from the fragment paths. The
`OpenedScanner` trait introduced for testability is a seam around the
existing `RemoteScanner` methods, whose network behavior (open drop-guard,
close-on-drop, id adoption) is unchanged.

## 5. Response serialization: identical bytes when no notes exist

A hint-free, config-free query adds **no notes**: `execute()` adds notes
only for hints, and the disabled rule adds none. With an empty collector:

- no `x-restate-query-notes` header is emitted — `serialize_notes` returns
  `None` for empty notes (`crates/admin/src/rest_api/query.rs:65–71`);
- the JSON body carries no `notes` key — `JsonWriter::finish` appends it
  only when `serialize_notes` returns `Some`
  (`rest_api/query.rs:275–278`), so the body stays exactly
  `{"rows":[...]}`;
- the Arrow IPC writer ignores the collector entirely
  (`crates/admin/src/query_utils.rs:41`), covering both the HTTP Arrow
  response and the cluster-controller query RPC.

Covered by `json_writer_appends_notes_and_stays_valid_json`
(`rest_api/query.rs`), which asserts the no-notes body has no `notes` key.

## 6. Test coverage of the invariance

- `pushdown_with_fragment_executing_scanner`
  (`storage-query-datafusion/src/pushdown/tests.rs`): runs the hint-free
  query first and asserts it produces **zero notes**, then asserts `EXPLAIN`
  of the hint-free query keeps `PartitionedExecutionPlan` and contains no
  `PartitionedFragmentExec`. Every other pushdown test also executes its
  query hint-free and requires the hinted run to return identical rows.
- `old_coordinator_to_new_scanner_has_no_fragment` (`restate-types`):
  fragment-free open request encoding is byte-identical to v1.7.
- `opened_reply_compat_both_directions` (`restate-types`): plain-scan
  replies decode identically in both version directions.
- `query_hints_and_statement_rejection`
  (`storage-query-datafusion/src/tests.rs`): a query without hints yields
  no notes.
- The full pre-existing query test suite runs on the new planning path
  unchanged (workspace run: 1433 passed).

## Deliberate or benign observable differences (hint-free queries too)

1. **SQL statements are rejected** (`SET`, `RESET`, `PREPARE`, `EXECUTE`,
   `DEALLOCATE`): `SQLOptions` now sets `with_allow_statements(false)`
   (context.rs:658–661). These were previously accepted *and functional*,
   with node-wide effect, because the old path executed them through the
   shared context's `execute_logical_plan` (DataFusion 54,
   `execution/context/mod.rs`):
   - `SET` → `set_variable` → `self.state.write().config_mut()
     .options_mut().set(..)` (mod.rs:1124–1125): the mutation landed in the
     shared state that every later query cloned from, so the changed option
     was genuinely **used** by all subsequent queries on that node until
     restart — not merely kept and never evaluated.
   - `PREPARE` optimized and stored the plan in the shared state
     (`store_prepared`, mod.rs:1573–1576; duplicate names rejected,
     `session_state.rs:990–996`); `EXECUTE` looked it up and ran it with
     literal parameters (`execute_prepared`, mod.rs:1534–1540);
     `DEALLOCATE` removed it. So `PREPARE`/`EXECUTE` really worked — but
     only against the same node, with one prepared-statement namespace
     shared across all API clients of that node.

   Closing this shared-state loophole is a prerequisite of per-query
   options and is release-noted as a breaking change
   (`release-notes/unreleased/query-engine-reject-set-statements.md`).
   Plain `SELECT`/`EXPLAIN` queries are unaffected.
2. **`information_schema.df_settings` gains one row**:
   `restate.pushdown_enabled` appears because config-extension entries are
   included in `ConfigOptions::entries()` (DataFusion
   `common/src/config.rs`) and `df_settings` is built from it. Purely
   additive.
3. **Queries that already contain hint syntax** (`/*+ ... */` with an
   unrecognized hint) now receive an informational note ("ignoring
   unrecognized query hint") in the response header/JSON `notes` key.
   Execution and results are unchanged — such hints were silently ignored
   before. Queries without hint syntax see no notes at all.
4. **`restate.*` keys are accepted** in
   `admin.query-engine.datafusion-options` (previously an unknown-namespace
   error). Absent such configuration, nothing changes.
