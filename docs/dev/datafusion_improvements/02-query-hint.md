# Phase 2: `/*+ enable pushdown */` query hint

## Design

Scan fragment pushdown must be selectable per query without affecting other
queries. DataFusion has no hint mechanism of its own, but the sqlparser
version it uses parses optimizer-hint comments that directly follow the
`SELECT` keyword (`SELECT /*+ ... */`) under the PostgreSQL dialect — which
is exactly the dialect Restate's query engine parses with. DataFusion's
planner then discards these hints, so Restate reads them from the AST
between `sql_to_statement` and `statement_to_plan`.

The hint value travels to the (phase 4) physical optimizer rule via a
DataFusion **config extension**: `RestateQueryOptions` under the `restate.`
namespace (`crates/storage-query-datafusion/src/query_options.rs`). Rules
receive `&ConfigOptions` and read the flag with
`config.extensions.get::<RestateQueryOptions>()`.

Per-query isolation comes from planning each query on a **cloned
`SessionState`**: `QueryContext::execute` clones the shared state (it
already did, but previously discarded the clone by planning through
`SessionContext::execute_logical_plan`, which takes a *fresh* clone), flips
the flag on the clone, and calls `SessionState::create_physical_plan`
directly. DataFusion documents that changes to a state clone are not
reflected in the shared context, and the config is copy-on-write.

Two supported enablement surfaces:

- per query: `SELECT /*+ enable pushdown */ ...` (case-insensitive,
  whitespace-normalized; also works under `EXPLAIN` and on the leftmost
  branch of set operations);
- node-wide: `restate.pushdown_enabled = "true"` in
  `admin.query-engine.datafusion-options` — this falls out of registering
  the config extension before user option overrides are applied, since
  `ConfigOptions::set` routes non-`datafusion.*` keys to extensions.

Notes (phase 1) emitted here: "scan fragment pushdown enabled by query
hint" / "... by configuration", and "ignoring unrecognized query hint:
'...'" for hint comments Restate does not recognize (they are ignored, not
errors, because pg_hint_plan-style comments in existing queries were
previously silently discarded and must keep working).

## The `SET` lockdown (breaking change)

`SQLOptions` now sets `.with_allow_statements(false)`. Previously,
`SET datafusion.* = ...` submitted over `/query` passed plan verification
and mutated the **shared node-wide** session state, leaking into all
concurrent and subsequent queries. With a per-query option namespace this
loophole had to close: `SET restate.pushdown_enabled = true` would have
enabled pushdown globally. See
`release-notes/unreleased/query-engine-reject-set-statements.md`.

## Assumptions

- sqlparser only attaches hints written *after* the `SELECT` keyword; a
  comment before `SELECT` is not a hint (verified by test).
- The `notes` field inside `RestateQueryOptions` bends the
  `ExtensionOptions::cloned` deep-clone contract (the sink Arc is shared
  between clones). This is sound because a fresh sink is installed on the
  per-query state before planning; sharing never crosses queries. The
  shared context's default extension holds an inert sink nobody reads.
- `SessionState::mark_start_execution` is re-called after mutating the
  config so `ExecutionProps` holds the current snapshot.

## Implementation

- `crates/storage-query-datafusion/src/hints.rs`: AST walk
  (`statement_hints`) + `is_enable_pushdown_hint`.
- `crates/storage-query-datafusion/src/query_options.rs`:
  `RestateQueryOptions` (`ExtensionOptions` by hand — the
  `extensions_options!` macro cannot carry the non-config notes handle).
- `crates/storage-query-datafusion/src/context.rs`: extension registration
  in `QueryContext::new` (before user overrides), hint extraction and
  per-query state mutation in `execute`, planning via
  `state.create_physical_plan(&plan)` and `TaskContext::from(&state)`,
  `.with_allow_statements(false)`.

## Testing

- `hints.rs` unit tests: extraction from plain SELECT, EXPLAIN, UNION,
  CTE; pre-SELECT comment not treated as hint; hint-text matching rules.
- `tests.rs::query_hints_and_statement_rejection` (end-to-end through the
  mock engine): recognized hint produces the note; unrecognized hint
  produces the ignore-note and still executes; hint-free query produces no
  notes; `SET` is rejected.
