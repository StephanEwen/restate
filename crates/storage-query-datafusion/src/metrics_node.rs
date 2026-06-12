// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `metrics_node` — live, point-in-time ingress gauges per node. One row per
//! node running the HTTP ingress; gathered cluster-wide via the node fan-out.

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

pub(crate) const TABLE_NAME: &str = "metrics_node";

const MIB: f64 = 1024.0 * 1024.0;

define_table!(
    /// Live ingress gauges per node.
    metrics_node(
        /// Generational node id.
        node_id: DataType::Utf8,
        /// Ingress throughput in MiB/sec.
        throughput: DataType::Float64,
        /// Number of currently open ingress connections.
        current_connections: DataType::UInt32,
        /// Admitted-but-in-flight ingress invocations.
        waiting_invocations: DataType::UInt32,
    )
);

/// Creates the local scanner that reads this node's ingress gauges.
pub fn create_scanner(metadata: Metadata) -> Arc<dyn Scan> {
    Arc::new(MetricsNodeScanner { metadata })
}

/// Registers the `metrics_node` fan-out table in the query context.
pub(crate) fn register_self(
    ctx: &QueryContext,
    metadata: Metadata,
    remote_scanner_manager: RemoteScannerManager,
    local_scanner: Option<Arc<dyn Scan>>,
) -> datafusion::common::Result<()> {
    let table = NodeFanOutTableProvider::new(
        MetricsNodeBuilder::schema(),
        Arc::new(RoleBasedNodeLocator::new(Role::HttpIngress, metadata)),
        remote_scanner_manager,
        local_scanner,
        TABLE_NAME,
    );
    ctx.register_non_partitioned_table(TABLE_NAME, Arc::new(table))
}

#[derive(Clone, derive_more::Debug)]
#[debug("MetricsNodeScanner")]
struct MetricsNodeScanner {
    metadata: Metadata,
}

impl Scan for MetricsNodeScanner {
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

        let node_id = self.metadata.my_node_id().to_string();
        stream_builder.spawn(async move {
            build_row(schema, tx, node_id).await;
            Ok(())
        });
        stream_builder.build()
    }
}

async fn build_row(
    schema: SchemaRef,
    tx: Sender<datafusion::common::Result<datafusion::arrow::record_batch::RecordBatch>>,
    node_id: String,
) {
    let snapshot = runtime_metrics().ingress_snapshot();
    let mut builder = MetricsNodeBuilder::new(schema);
    {
        let mut row = builder.row();
        row.node_id(&node_id);
        row.throughput(snapshot.throughput_bytes_per_sec / MIB);
        row.current_connections(snapshot.current_connections);
        row.waiting_invocations(snapshot.waiting_invocations);
    }
    let _ = tx.send(builder.finish()).await;
}
