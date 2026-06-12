# Release Notes: Live runtime metrics in the Web UI

## New Feature

### What Changed

The Web UI Overview page now shows a band of live, point-in-time throughput tiles
for the running server:

- **Invocations/s** — new invocations across all partition leaders.
- **Events/s** — journal events written across all partition leaders.
- **Actions/s** — user-facing actions (invoke / result / getState / setState /
  run / completeAwakeable / awaitPromise / completePromise / setTimer / call /
  send), metered by payload size at one action per started 64 KiB.
- **Ingress**, **Invoker → Service**, and **Bifrost** throughput in MiB/s.

These are exposed as three new ephemeral DataFusion system tables, queryable via
the admin `/query` endpoint:

- `metric_processor` — one row per partition leader: `leader_id`, `partition_id`,
  `invocations`, `events`, `actions`, `invoker_to_service_throughput` (MiB/s).
- `metrics_node` — one row per node running the ingress: `node_id`, `throughput`
  (MiB/s), `current_connections`, `waiting_invocations`.
- `metrics_log` — one row per log: `log_id`, `append_rate` (MiB/s).

The UI aggregates these by summing across rows. Example:

```sql
SELECT sum(invocations), sum(events), sum(actions),
       sum(invoker_to_service_throughput)
FROM metric_processor;
```

### Notes

- The metrics are **ephemeral, point-in-time gauges**: no durability, no
  history. Only the latest per-second rates are kept in memory.
- They are gathered cluster-wide over the existing DataFusion node fan-out, which
  runs on a dedicated, isolated network swimlane and is best-effort (an
  unreachable node is reported as a query warning, not a failure). Gossip and
  failure detection are never involved.
- Collection is designed to be cheap on hot paths: partition-processor activity
  counters are plain non-atomic increments on the single-threaded apply loop;
  byte counters on concurrent paths (ingress, invoker, bifrost) use a single
  relaxed `fetch_add`; `waiting_invocations` is derived at scan time from the
  existing ingress load-shed semaphore.
