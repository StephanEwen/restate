# Phase 1: Query execution notes

## Design

Queries need a side channel for informational messages ("using scan fragment
pushdown", "cannot push down scan fragment: expression not serializable",
"partition 7: scanner did not apply fragment, falling back") that the UI can
display next to query results. These notes are advisory: they never affect
results and must not break existing clients.

A per-query collector, `QueryNotes` (`crates/storage-query-datafusion/src/notes.rs`),
is created in `QueryContext::execute` and returned in `QueryResult`. It is a
cheaply clonable `Arc<Mutex<Vec<QueryNote>>>` handle, modeled after the
existing `NodeWarnings` mechanism used by node-fan-out tables
(`node_fan_out.rs`). Handles can be embedded anywhere along the query's
life: later phases clone the handle into the per-query session config (so
the optimizer rule can attach planning notes) and into execution plan nodes
(so per-partition fallback events can be recorded while streaming).

Surfacing on `POST /query` (`crates/admin/src/rest_api/query.rs`):

- **`x-restate-query-notes` response header** (both content types): a JSON
  array of `{"message": ...}` objects containing the notes known when the
  response starts streaming — i.e. all planning-time notes. Omitted when
  empty.
- **JSON body key `notes`** (only for `Accept: application/json`): the same
  array shape, written when the result stream finishes, so it contains the
  complete set including execution-time notes. Omitted when empty. The JSON
  body was always `{"rows": [...]}` with an explicit code comment reserving
  the right to add sibling keys, so this is backwards compatible.

The cluster-controller gRPC query path continues to use the separate
`node_warnings` mechanism; notes are not mapped into gRPC responses for now
(the gRPC `QueryWarning` message implies a per-node failure, which notes are
not).

## Assumptions

- Arrow IPC responses cannot carry execution-time notes: HTTP headers are
  sent before the body streams, and the Arrow stream format has no trailer
  metadata. Clients needing execution-time notes (the UI) use the JSON
  format. HTTP trailers were considered and rejected for client-support
  reasons.
- Adding a sibling key to the JSON response object does not break existing
  consumers (they parse an object and read `rows`).
- Note messages are produced by Restate code and are ASCII; if a message
  ever fails `HeaderValue` construction, the header is silently omitted
  rather than failing the query.

## Implementation

- `crates/storage-query-datafusion/src/notes.rs`: `QueryNote { message }`,
  `QueryNotes` collector (`add`, `snapshot`, `is_empty`).
- `crates/storage-query-datafusion/src/context.rs`: `QueryContext::execute`
  creates the collector; `QueryResult` gains a `notes` field.
- `crates/admin/src/query_utils.rs`: `RecordBatchWriter::new` receives the
  `QueryNotes` handle; the Arrow IPC writer ignores it.
- `crates/admin/src/rest_api/query.rs`: `JsonWriter` appends
  `,"notes":[...]` before the closing brace in `finish()`; the handler adds
  the `x-restate-query-notes` header from a snapshot taken before streaming.

## Testing

`crates/admin/src/rest_api/query.rs` unit test
`json_writer_appends_notes_and_stays_valid_json` covers: notes added both
before and after batches are written (planning- vs execution-time), the
no-notes body remaining exactly backwards compatible (no `notes` key), and
the empty-result-set case — all asserted by parsing the produced body as
JSON. End-to-end verification of note content happens in the phases that
actually emit notes (2, 4, 5).
