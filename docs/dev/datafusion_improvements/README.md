# DataFusion query-engine improvements: scan fragment pushdown

This folder documents a series of changes that teach Restate's distributed
SQL query engine (DataFusion-based, exposed on the admin API `POST /query`)
to push parts of the physical query plan — "scan fragments" — to the nodes
that host the partition data, instead of streaming all raw rows back to the
coordinating node.

## Background

Restate executes SQL queries with a single-coordinator model: the node that
receives the query builds and runs the entire DataFusion physical plan.
Partitioned tables scan each Restate partition either locally or through a
remote scanner RPC (`crates/types/src/net/remote_query_scanner.rs`); remote
scans support projection, best-effort ("inexact") filtering, and per-scan
limits, but every surviving row travels to the coordinator, which performs
all filtering (again, exactly), projection computation, and aggregation.

With fragment pushdown, an eligible chain of physical operators directly
above a partitioned scan — `FilterExec`, `ProjectionExec`, and (finally)
`AggregateExec` in `Partial` mode — is serialized with `datafusion-proto`
and executed on the node hosting the partition. Only the fragment's output
(e.g. partial aggregate states) travels back.

## Phases

| doc | phase | content |
|---|---|---|
| [01-query-notes.md](01-query-notes.md) | 1 | Informational query notes returned from planning/execution, surfaced via the `/query` HTTP API |
| [02-query-hint.md](02-query-hint.md) | 2 | `/*+ enable pushdown */` query hint extraction and per-query config plumbing |
| [03-wire-protocol.md](03-wire-protocol.md) | 3 | Remote scanner wire-protocol extension for fragments + version compatibility tests |
| [04-fragment-pushdown.md](04-fragment-pushdown.md) | 4 | Fragment pushdown for predicates and projections: scanner-side execution, optimizer rule, fallback path |
| [05-aggregation-pushdown.md](05-aggregation-pushdown.md) | 5 | Fragment pushdown for partial aggregation and plain GROUP BY |
| [06-no-pushdown-invariance.md](06-no-pushdown-invariance.md) | — | Verification that queries which don't enable pushdown are unaffected |

## Core invariants

Two invariants carry the correctness argument across all phases; every
change should preserve them:

1. **The coordinator never assumes remote enforcement.** The fragment is the
   single owner of filtering/projection/partial-aggregation semantics. The
   coordinator keeps an executable copy of the fragment and runs it itself
   for local partitions and for any remote partition whose scanner did not
   (or could not) apply the fragment. The plan above the network boundary
   only ever sees batches in the fragment's output schema.
2. **The fragment leaf only reads raw table columns.** All computation
   (casts, arithmetic, scalar functions, aggregation) lives in operators
   above the leaf. This guarantees the pre-fragment scan protocol can always
   serve as the fragment's input, which is what makes the fallback path
   universally applicable.

Schema divergence between coordinator and scanner is prevented by
construction for same-version clusters and collapses to the fallback path
otherwise (fragment format version tag, decode-time output-schema check).
It is a performance event, never a correctness event.
