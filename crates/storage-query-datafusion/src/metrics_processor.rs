// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `metrics_processor` — live, point-in-time activity rates per partition
//! processor leader. One row per partition currently led on a node; gathered
//! cluster-wide via the (best-effort, isolated) node fan-out.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use tokio::sync::mpsc::Sender;

use restate_core::Metadata;
use restate_core::runtime_metrics::runtime_metrics;
use restate_types::nodes_config::Role;

use crate::context::QueryContext;
use crate::node_fan_out::{NodeFanOutTableProvider, RoleBasedNodeLocator};
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::table_macro::*;
use crate::table_providers::Scan;
use crate::table_util::Builder;

pub(crate) const TABLE_NAME: &str = "metrics_processor";

const MIB: f64 = 1024.0 * 1024.0;

define_table!(
    /// Live per-second activity rates for each partition processor leader.
    metrics_processor(
        /// Generational node id of the node currently leading this partition.
        leader_id: DataType::Utf8,
        /// Partition id (for drill-down / grouping).
        partition_id: DataType::UInt32,
        /// New invocations per second.
        invocations: DataType::Float64,
        /// Journal events written per second.
        events: DataType::Float64,
        /// User-facing actions per second (metered per started 64 KiB of payload).
        actions: DataType::Float64,
        /// Throughput from the invoker to the services, in MiB/sec.
        invoker_to_service_throughput: DataType::Float64,
        /// Invoker concurrency slots currently available for this partition.
        invoker_available_slots: DataType::UInt32,
        /// Invoker concurrency slots currently in use for this partition.
        invoker_used_slots: DataType::UInt32,
    )
);

/// Creates the local scanner that reads this node's per-leader metric snapshots.
pub fn create_scanner(metadata: Metadata) -> Arc<dyn Scan> {
    Arc::new(MetricsProcessorScanner { metadata })
}

/// Registers the `metrics_processor` fan-out table in the query context.
pub(crate) fn register_self(
    ctx: &QueryContext,
    metadata: Metadata,
    remote_scanner_manager: RemoteScannerManager,
    local_scanner: Option<Arc<dyn Scan>>,
) -> datafusion::common::Result<()> {
    let table = NodeFanOutTableProvider::new(
        MetricsProcessorBuilder::schema(),
        Arc::new(RoleBasedNodeLocator::new(Role::Worker, metadata)),
        remote_scanner_manager,
        local_scanner,
        TABLE_NAME,
    );
    ctx.register_non_partitioned_table(TABLE_NAME, Arc::new(table))
}

#[derive(Clone, derive_more::Debug)]
#[debug("MetricsProcessorScanner")]
struct MetricsProcessorScanner {
    metadata: Metadata,
}

impl Scan for MetricsProcessorScanner {
    fn scan(
        &self,
        projection: SchemaRef,
        _filters: &[Expr],
        _batch_size: usize,
        _limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let schema = projection.clone();
        let mut stream_builder = RecordBatchReceiverStream::builder(projection, 1);
        let tx = stream_builder.tx();

        let leader_id = self.metadata.my_node_id().to_string();
        let snapshots = runtime_metrics().processor_snapshots();
        stream_builder.spawn(async move {
            build_rows(schema, tx, leader_id, snapshots).await;
            Ok(())
        });
        stream_builder.build()
    }
}

async fn build_rows(
    schema: SchemaRef,
    tx: Sender<datafusion::common::Result<datafusion::arrow::record_batch::RecordBatch>>,
    leader_id: String,
    snapshots: Vec<(
        restate_types::identifiers::PartitionId,
        restate_core::runtime_metrics::ProcessorMetricsSnapshot,
    )>,
) {
    let mut builder = MetricsProcessorBuilder::new(schema);
    for (partition_id, s) in snapshots {
        // Invoker concurrency slots are a live gauge read at scan time (None if
        // this partition's invoker is unlimited / not yet running).
        let (available_slots, used_slots) = runtime_metrics()
            .invoker_slots(partition_id)
            .unwrap_or((0, 0));

        let mut row = builder.row();
        row.leader_id(&leader_id);
        row.partition_id(u32::from(partition_id));
        row.invocations(s.invocations_per_sec);
        row.events(s.events_per_sec);
        row.actions(s.actions_per_sec);
        row.invoker_to_service_throughput(s.invoker_to_service_bytes_per_sec / MIB);
        row.invoker_available_slots(available_slots);
        row.invoker_used_slots(used_slots);
    }
    if !builder.empty() {
        let _ = tx.send(builder.finish()).await;
    }
}
