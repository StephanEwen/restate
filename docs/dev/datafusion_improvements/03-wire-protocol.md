# Phase 3: Remote scanner wire protocol extension for fragments

## Design

The remote scanner protocol (`crates/types/src/net/remote_query_scanner.rs`)
gains the ability to ship a physical plan fragment with the open request and
to acknowledge whether the scanner applied it:

- `RemoteQueryScannerOpen.fragment: Option<RemoteQueryScannerFragment>`
  (new bilrost tag 9). The fragment carries a **format version**, the
  `datafusion-proto` serialized plan, and the Arrow IPC schema of the
  fragment's output. All pre-existing fields keep their exact meaning — in
  particular `projection_schema_bytes` (tag 4) remains the *scan* projection
  (the fragment leaf's input), **not** the fragment output schema. This is
  deliberate: a scanner that ignores the fragment field serves precisely the
  plain scan that the coordinator's fallback path consumes.
- `RemoteQueryScannerOpened::FragmentSuccess(FragmentOpened)` (new variant,
  tag 2) with `scanner_id` and `fragment_applied: bool`. Servers use this
  variant **only when the request carried a fragment** — callers that never
  send fragments predate the variant and never need to decode it.

### Compatibility matrix

| coordinator | scanner | behavior |
|---|---|---|
| old | old | unchanged (`Success`) |
| old | new | request has no fragment → scanner replies `Success` (old variant) |
| new (fragment) | old | scanner ignores unknown field 9 (bilrost relaxed decode), serves a plain scan, replies `Success`; the missing fragment ack tells the coordinator to execute the fragment itself |
| new (fragment) | new | scanner replies `FragmentSuccess { fragment_applied }`; `false` means plain scan (decode failure / version mismatch) and triggers the same coordinator-side fallback |

Fragment format **version**: `datafusion-proto` explicitly does not
guarantee plan compatibility across DataFusion versions, so scanners must
only apply fragments whose version matches exactly; on mismatch they serve
the plain scan and ack `fragment_applied: false`. The version constant is
owned by the query-engine crate (phase 4) and must be bumped on every
DataFusion upgrade and on any change to the fragment encoding.

### Why a new variant instead of a field on `Success`

bilrost encodes single-field oneof variants as the field's message directly
at the variant tag; multi-field variants use a different (embedded-message)
encoding. Adding a field to `Success { scanner_id }` would therefore have
changed its wire shape. A new variant is additive and, because it is only
sent in reply to fragment-bearing requests, old coordinators never see it.

## Assumptions (verified by tests)

- bilrost's relaxed `decode` (used by `bilrost_wire_codec!` /
  `decode_as_bilrost`) ignores unknown fields — both the new tag-9 field in
  `Open` and, hypothetically, unknown oneof variants.
- The client (`RemoteScannerServiceProxy::open`) awaits the open reply
  before requesting batches, so `fragment_applied` is always known before
  the first batch is interpreted. (The scanner-id is client-minted to allow
  pipelining `Next` before the reply, but the current client does not
  pipeline; if that optimization is ever added, fragment-bearing opens must
  keep awaiting the ack, or buffer batches until it arrives.)

## Implementation

- `crates/types/src/net/remote_query_scanner.rs`: new messages + variant,
  compat tests.
- `crates/storage-query-datafusion/src/remote_query_scanner_client.rs`:
  `RemoteScanner::fragment_applied()` populated from the reply; plain scans
  send `fragment: None`.
- `crates/storage-query-datafusion/src/remote_query_scanner_server.rs` /
  `scanner_task.rs`: `ScannerTask::spawn` reports whether the fragment was
  applied (always `false` until phase 4) and `on_open` answers
  fragment-bearing requests with `FragmentSuccess`.

## Testing

`fragment_wire_compat` tests in `remote_query_scanner.rs` replicate the
pre-v1.8 message shapes and assert, at the encoded-bytes level, all four
coordinator/scanner version combinations: fragment-bearing `Open` decoded by
the old shape (unknown field ignored, all other fields intact), old `Open`
decoded by the new shape (`fragment == None`), `Success` replies in both
directions, `Failure` unchanged, and `FragmentSuccess` round-trip.
