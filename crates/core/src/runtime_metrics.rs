// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Process-global registry of **ephemeral, point-in-time** runtime metrics.
//!
//! These are best-effort gauges used to power the live throughput tiles in the
//! Web UI. They carry **no durability and no history** — only the latest
//! per-second rates are kept in memory. They are gathered cluster-wide over the
//! isolated DataFusion node fan-out (see the `metric_processor`, `metrics_node`
//! and `metrics_log` tables in `restate-storage-query-datafusion`), so they
//! never touch gossip / failure detection.
//!
//! ## Hot-path cost
//!
//! - Per-partition activity counters (invocations/events/actions) are kept as
//!   plain non-atomic `u64` inside the single-threaded partition-processor apply
//!   loop; the processor computes per-second rates on its existing ~500ms status
//!   tick and [`publish_processor`](RuntimeMetrics::publish_processor)es a
//!   snapshot here. No atomics on that hot path.
//! - Byte counters that are written from genuinely concurrent paths (invoker
//!   tasks, ingress requests, bifrost appends) use a single **relaxed**
//!   `fetch_add` — never a CAS, never a syscall.
//! - `current_connections` / `waiting_invocations` are read **at scan time**
//!   (the latter from the existing ingress load-shed semaphore), so they cost
//!   nothing on the request path.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use tokio::time::{Instant, MissedTickBehavior};

use restate_types::identifiers::PartitionId;

use crate::cancellation_watcher;

static RUNTIME_METRICS: LazyLock<RuntimeMetrics> = LazyLock::new(RuntimeMetrics::default);

/// Returns the process-global [`RuntimeMetrics`] registry.
pub fn runtime_metrics() -> &'static RuntimeMetrics {
    &RUNTIME_METRICS
}

/// Per-partition-leader rate snapshot, published by the partition processor on
/// its status tick. All rates are per second.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessorMetricsSnapshot {
    pub invocations_per_sec: f64,
    pub events_per_sec: f64,
    pub actions_per_sec: f64,
    pub invoker_to_service_bytes_per_sec: f64,
}

/// Point-in-time ingress gauges for a node.
#[derive(Clone, Copy, Debug, Default)]
pub struct IngressMetricsSnapshot {
    pub throughput_bytes_per_sec: f64,
    pub current_connections: u32,
    pub waiting_invocations: u32,
}

#[derive(Default)]
struct IngressMetrics {
    /// Cumulative bytes seen at the ingress (request + response bodies).
    /// Written with a single relaxed `fetch_add` per request.
    cumulative_bytes: AtomicU64,
    /// Number of currently open ingress connections.
    current_connections: AtomicU32,
    /// Latest throughput rate (bytes/sec), `f64` bits; published by the sampler.
    throughput_bits: AtomicU64,
    /// Number of in-flight ingress requests currently blocked awaiting an
    /// invocation result — i.e. request-response `call`s and `attach`es.
    /// Maintained by [`IngressAwaitingResultGuard`]; surfaced as
    /// `waiting_invocations`. Fire-and-forget `send`s and non-blocking output
    /// polls are deliberately excluded.
    awaiting_result: AtomicU32,
}

/// Handle to a partition invoker's concurrency-slot accounting. `available` is
/// the live atomic the invoker decrements on acquire / increments on release;
/// `capacity` is the configured limit, so `used = capacity - available`.
struct InvokerSlotsHandle {
    available: Arc<AtomicUsize>,
    capacity: u32,
}

/// Process-global ephemeral runtime metrics. Obtain via [`runtime_metrics`].
#[derive(Default)]
pub struct RuntimeMetrics {
    /// Published per-leader rate snapshots (one entry per partition led on this
    /// node). Written every ~500ms by the processor; read at scan time.
    processors: Mutex<HashMap<PartitionId, ProcessorMetricsSnapshot>>,
    /// Cumulative invoker→service bytes per partition. Written by invoker tasks
    /// (relaxed add), read by the owning processor to compute its rate.
    invoker_bytes: Mutex<HashMap<PartitionId, Arc<AtomicU64>>>,
    /// Per-partition invoker concurrency-slot accounting. Registered by the
    /// invoker when its quota is created; read at scan time for the table.
    invoker_slots: Mutex<HashMap<PartitionId, InvokerSlotsHandle>>,
    ingress: IngressMetrics,
    /// Cumulative bytes appended to bifrost per log id. Written on the bifrost
    /// append path, read by the node sampler.
    log_bytes: Mutex<HashMap<u32, Arc<AtomicU64>>>,
    /// Published per-log append rates (bytes/sec). Written by the node sampler,
    /// read at scan time.
    log_rates: Mutex<HashMap<u32, f64>>,
}

// ----- partition processor (metric_processor table) -----

impl RuntimeMetrics {
    /// Publishes (inserts or replaces) the rate snapshot for a partition this
    /// node currently leads.
    pub fn publish_processor(&self, partition_id: PartitionId, snapshot: ProcessorMetricsSnapshot) {
        self.processors
            .lock()
            .unwrap()
            .insert(partition_id, snapshot);
    }

    /// Removes a partition's snapshot (e.g. on losing leadership or shutdown).
    pub fn remove_processor(&self, partition_id: PartitionId) {
        self.processors.lock().unwrap().remove(&partition_id);
    }

    /// Snapshot of all locally-led partitions, for the table scanner.
    pub fn processor_snapshots(&self) -> Vec<(PartitionId, ProcessorMetricsSnapshot)> {
        self.processors
            .lock()
            .unwrap()
            .iter()
            .map(|(id, s)| (*id, *s))
            .collect()
    }

    /// Returns the cumulative invoker→service byte counter for a partition,
    /// creating it on first use. Shared between the invoker (writer) and the
    /// owning partition processor (reader).
    pub fn invoker_bytes_counter(&self, partition_id: PartitionId) -> Arc<AtomicU64> {
        self.invoker_bytes
            .lock()
            .unwrap()
            .entry(partition_id)
            .or_default()
            .clone()
    }

    /// Registers the invoker concurrency-slot accounting for a partition (called
    /// once when the partition's invoker quota is created). `available` is the
    /// live atomic the invoker maintains; `capacity` is the configured limit.
    pub fn set_invoker_slots(
        &self,
        partition_id: PartitionId,
        available: Arc<AtomicUsize>,
        capacity: u32,
    ) {
        self.invoker_slots.lock().unwrap().insert(
            partition_id,
            InvokerSlotsHandle {
                available,
                capacity,
            },
        );
    }

    /// Current `(available, used)` invoker concurrency slots for a partition, if
    /// the partition runs a slot-limited invoker. Read at scan time.
    pub fn invoker_slots(&self, partition_id: PartitionId) -> Option<(u32, u32)> {
        self.invoker_slots
            .lock()
            .unwrap()
            .get(&partition_id)
            .map(|h| {
                let available = h.available.load(Ordering::Relaxed).min(u32::MAX as usize) as u32;
                let used = h.capacity.saturating_sub(available);
                (available, used)
            })
    }
}

// ----- ingress (metrics_node table) -----

impl RuntimeMetrics {
    /// Records `bytes` seen at the ingress with a single relaxed add.
    #[inline]
    pub fn add_ingress_bytes(&self, bytes: u64) {
        self.ingress
            .cumulative_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Increments the open-connection gauge.
    #[inline]
    pub fn inc_ingress_connections(&self) {
        self.ingress
            .current_connections
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Decrements the open-connection gauge.
    #[inline]
    pub fn dec_ingress_connections(&self) {
        self.ingress
            .current_connections
            .fetch_sub(1, Ordering::Relaxed);
    }

    /// Marks the start of an ingress request that blocks awaiting an invocation
    /// result — a request-response `call` or an `attach`. Hold the returned
    /// guard across the await; dropping it (on normal completion, an early `?`
    /// return, or a dropped/cancelled response future when the client
    /// disconnects mid-wait) decrements the gauge. Powers `waiting_invocations`
    /// in the `metrics_node` table.
    ///
    /// Fire-and-forget `send`s (which only await the submit ack) and
    /// non-blocking output polls must NOT call this.
    #[inline]
    pub fn ingress_awaiting_result(&self) -> IngressAwaitingResultGuard {
        self.ingress.awaiting_result.fetch_add(1, Ordering::Relaxed);
        IngressAwaitingResultGuard(())
    }

    /// Reads the cumulative ingress byte counter (used by the sampler).
    pub fn ingress_cumulative_bytes(&self) -> u64 {
        self.ingress.cumulative_bytes.load(Ordering::Relaxed)
    }

    /// Publishes the latest ingress throughput rate (bytes/sec).
    pub fn publish_ingress_throughput(&self, bytes_per_sec: f64) {
        self.ingress
            .throughput_bits
            .store(bytes_per_sec.to_bits(), Ordering::Relaxed);
    }

    /// Current ingress gauges for the table scanner.
    pub fn ingress_snapshot(&self) -> IngressMetricsSnapshot {
        IngressMetricsSnapshot {
            throughput_bytes_per_sec: f64::from_bits(
                self.ingress.throughput_bits.load(Ordering::Relaxed),
            ),
            current_connections: self.ingress.current_connections.load(Ordering::Relaxed),
            waiting_invocations: self.ingress.awaiting_result.load(Ordering::Relaxed),
        }
    }
}

/// RAII guard counting one in-flight ingress request that is blocked awaiting
/// an invocation result. Created by [`RuntimeMetrics::ingress_awaiting_result`]:
/// increments the gauge on creation and decrements it on drop, so the count is
/// released on normal completion, early returns, and dropped/cancelled response
/// futures (e.g. the client disconnects mid-wait).
#[must_use = "hold the guard for the duration of the awaited result"]
pub struct IngressAwaitingResultGuard(());

impl Drop for IngressAwaitingResultGuard {
    fn drop(&mut self) {
        runtime_metrics()
            .ingress
            .awaiting_result
            .fetch_sub(1, Ordering::Relaxed);
    }
}

// ----- bifrost logs (metrics_log table) -----

impl RuntimeMetrics {
    /// Returns the cumulative append-byte counter for a log id, creating it on
    /// first use. Written on the bifrost append path with a relaxed add.
    pub fn log_bytes_counter(&self, log_id: u32) -> Arc<AtomicU64> {
        self.log_bytes
            .lock()
            .unwrap()
            .entry(log_id)
            .or_default()
            .clone()
    }

    /// Snapshot of `(log_id, cumulative_bytes)` for the sampler.
    pub fn log_cumulative_bytes(&self) -> Vec<(u32, u64)> {
        self.log_bytes
            .lock()
            .unwrap()
            .iter()
            .map(|(id, c)| (*id, c.load(Ordering::Relaxed)))
            .collect()
    }

    /// Publishes the latest per-log append rate (bytes/sec).
    pub fn publish_log_rate(&self, log_id: u32, bytes_per_sec: f64) {
        self.log_rates.lock().unwrap().insert(log_id, bytes_per_sec);
    }

    /// Published per-log append rates for the table scanner.
    pub fn log_rates(&self) -> Vec<(u32, f64)> {
        self.log_rates
            .lock()
            .unwrap()
            .iter()
            .map(|(id, r)| (*id, *r))
            .collect()
    }
}

/// Default sampling interval for the node-level ingress/log rate sampler.
pub const DEFAULT_SAMPLE_INTERVAL: Duration = Duration::from_secs(2);

/// Runs the node-level sampler that converts the cumulative ingress and bifrost
/// byte counters into per-second rates. Cheap: a handful of relaxed atomic loads
/// per tick, fully off any hot path. Runs until the task center shuts down.
///
/// Partition-processor rates are *not* computed here — each processor publishes
/// its own snapshot on its status tick (see [`RuntimeMetrics::publish_processor`]).
pub async fn run_rate_sampler(interval: Duration) -> anyhow::Result<()> {
    let metrics = runtime_metrics();
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    let mut last_at = Instant::now();
    let mut last_ingress_bytes = metrics.ingress_cumulative_bytes();
    let mut last_log_bytes: HashMap<u32, u64> =
        metrics.log_cumulative_bytes().into_iter().collect();

    let mut shutdown = std::pin::pin!(cancellation_watcher());
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            now = ticker.tick() => {
                let elapsed = now.saturating_duration_since(last_at).as_secs_f64();
                last_at = now;
                if elapsed <= 0.0 {
                    continue;
                }

                let ingress_bytes = metrics.ingress_cumulative_bytes();
                let delta = ingress_bytes.saturating_sub(last_ingress_bytes);
                metrics.publish_ingress_throughput(delta as f64 / elapsed);
                last_ingress_bytes = ingress_bytes;

                for (log_id, bytes) in metrics.log_cumulative_bytes() {
                    let prev = last_log_bytes.get(&log_id).copied().unwrap_or(0);
                    let delta = bytes.saturating_sub(prev);
                    metrics.publish_log_rate(log_id, delta as f64 / elapsed);
                    last_log_bytes.insert(log_id, bytes);
                }
            }
        }
    }
    Ok(())
}
