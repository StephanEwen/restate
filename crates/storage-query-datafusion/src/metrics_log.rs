// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `metrics_log` — live, point-in-time bifrost append rate per log. One row per
//! log written on a node; gathered cluster-wide via the node fan-out.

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

pub(crate) const TABLE_NAME: &str = "metrics_log";

const MIB: f64 = 1024.0 * 1024.0;

define_table!(
    /// Live bifrost append rate per log.
    metrics_log(
        /// The log id.
        log_id: DataType::UInt32,
        /// Bytes appended to bifrost per second, in MiB/sec.
        append_rate: DataType::Float64,
    )
);

/// Creates the local scanner that reads this node's per-log append rates.
pub fn create_scanner(metadata: Metadata) -> Arc<dyn Scan> {
    Arc::new(MetricsLogScanner { metadata })
}

/// Registers the `metrics_log` fan-out table in the query context.
pub(crate) fn register_self(
    ctx: &QueryContext,
    metadata: Metadata,
    remote_scanner_manager: RemoteScannerManager,
    local_scanner: Option<Arc<dyn Scan>>,
) -> datafusion::common::Result<()> {
    let table = NodeFanOutTableProvider::new(
        MetricsLogBuilder::schema(),
        Arc::new(RoleBasedNodeLocator::new(Role::Worker, metadata)),
        remote_scanner_manager,
        local_scanner,
        TABLE_NAME,
    );
    ctx.register_non_partitioned_table(TABLE_NAME, Arc::new(table))
}

#[derive(Clone, derive_more::Debug)]
#[debug("MetricsLogScanner")]
struct MetricsLogScanner {
    // Kept for symmetry with the other node-fan-out scanners and to allow future
    // per-node attribution; the rate data itself is read from the global registry.
    #[allow(dead_code)]
    metadata: Metadata,
}

impl Scan for MetricsLogScanner {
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

        let rates = runtime_metrics().log_rates();
        stream_builder.spawn(async move {
            build_rows(schema, tx, rates).await;
            Ok(())
        });
        stream_builder.build()
    }
}

async fn build_rows(
    schema: SchemaRef,
    tx: Sender<datafusion::common::Result<datafusion::arrow::record_batch::RecordBatch>>,
    rates: Vec<(u32, f64)>,
) {
    let mut builder = MetricsLogBuilder::new(schema);
    for (log_id, bytes_per_sec) in rates {
        let mut row = builder.row();
        row.log_id(log_id);
        row.append_rate(bytes_per_sec / MIB);
    }
    if !builder.empty() {
        let _ = tx.send(builder.finish()).await;
    }
}
