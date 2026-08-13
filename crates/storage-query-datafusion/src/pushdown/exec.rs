// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Statistics, internal_err};
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, Time,
};
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream,
};
use futures::stream::{self, StreamExt, TryStreamExt};

use restate_types::identifiers::PartitionId;
use restate_types::net::remote_query_scanner::{
    RemoteQueryScannerFragment, RemoteQueryScannerOpen, RemoteQueryScannerPredicate,
};
use restate_types::sharding::KeyRange;

use crate::notes::QueryNotes;
use crate::pushdown::fragment::bind_fragment_leaf;
use crate::remote_query_scanner_client::{drive_scanner, opened_scanner_stream};
use crate::remote_query_scanner_manager::{PartitionLocation, RemoteScannerManager};
use crate::table_providers::{LogicalPartition, MeteredStream, ProjectedColumns};
use crate::{encode_expr, encode_schema};

/// Coordinator-side execution plan replacing a `[FilterExec|ProjectionExec]*`
/// chain over a `PartitionedExecutionPlan`. Per physical partition it either
/// receives the fragment's output from a fragment-executing remote scanner,
/// or executes the fragment itself over the partition's (local or plain
/// remote) scan stream. Either way, every emitted batch has the fragment's
/// output schema — nothing above this node depends on where the fragment ran.
#[derive(Debug)]
pub(crate) struct PartitionedFragmentExec {
    /// The executable fragment (leaf = `FragmentLeafExec`), used for local
    /// partitions and for fallback execution over remote plain scans.
    template: Arc<dyn ExecutionPlan>,
    /// Wire representation of `template`, shipped in open requests.
    encoded_fragment: RemoteQueryScannerFragment,
    logical_partitions: Vec<LogicalPartition>,
    /// The fragment leaf's input schema (the scan projection).
    scan_schema: SchemaRef,
    /// Scan-level predicate, best-effort filtering + storage narrowing on the
    /// scanner exactly as in plain scans.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    manager: RemoteScannerManager,
    table_name: String,
    output_schema: SchemaRef,
    properties: Arc<PlanProperties>,
    notes: QueryNotes,
    metrics: ExecutionPlanMetricsSet,
}

impl PartitionedFragmentExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        template: Arc<dyn ExecutionPlan>,
        encoded_fragment: RemoteQueryScannerFragment,
        logical_partitions: Vec<LogicalPartition>,
        scan_schema: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        manager: RemoteScannerManager,
        table_name: String,
        properties: Arc<PlanProperties>,
        notes: QueryNotes,
    ) -> Self {
        let output_schema = template.schema();
        Self {
            template,
            encoded_fragment,
            logical_partitions,
            scan_schema,
            predicate,
            limit,
            manager,
            table_name,
            output_schema,
            properties,
            notes,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Names of the pushed operators, top-down, for display purposes.
    fn pushed_operator_names(&self) -> Vec<&str> {
        let mut names = Vec::new();
        let mut node = &self.template;
        loop {
            names.push(node.name());
            match node.children().first() {
                Some(child) => node = child,
                None => break,
            }
        }
        names
    }

    /// Produces the fragment-output stream for a single physical partition.
    fn partition_stream(
        &self,
        partition_id: PartitionId,
        range: KeyRange,
        batch_size: usize,
        elapsed_compute: Time,
        ctx: &Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        match self
            .manager
            .get_partition_target_node(partition_id)
            .map_err(|e| DataFusionError::External(e.into()))?
        {
            PartitionLocation::Local => {
                let scanner = self
                    .manager
                    .local_partition_scanner(&self.table_name)
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "expected a local partition scanner for table {}",
                            self.table_name
                        ))
                    })?;
                let raw = scanner
                    .scan_partition(
                        partition_id,
                        range,
                        self.scan_schema.clone(),
                        self.predicate.clone(),
                        batch_size,
                        self.limit,
                        elapsed_compute,
                    )
                    .map_err(|e| DataFusionError::External(e.into()))?;
                let bound = bind_fragment_leaf(&self.template, raw)?;
                bound.execute(0, ctx.clone())
            }
            PartitionLocation::Remote { node_id } => {
                let scanner_id = self.manager.allocate_scanner_id();
                let service = self.manager.remote_scanner_service();
                let open_request = RemoteQueryScannerOpen {
                    partition_id,
                    range,
                    table: self.table_name.clone(),
                    projection_schema_bytes: encode_schema(&self.scan_schema),
                    limit: self
                        .limit
                        .map(|limit| u64::try_from(limit).expect("limit to fit in a u64")),
                    batch_size: u64::try_from(batch_size).expect("batch_size to fit in a u64"),
                    predicate: self
                        .predicate
                        .as_ref()
                        .map(|predicate| {
                            Ok::<_, DataFusionError>(RemoteQueryScannerPredicate {
                                serialized_physical_expression: encode_expr(predicate)?,
                            })
                        })
                        .transpose()?,
                    scanner_id: Some(scanner_id),
                    fragment: Some(self.encoded_fragment.clone()),
                };

                let template = self.template.clone();
                let scan_schema = self.scan_schema.clone();
                let output_schema = self.output_schema.clone();
                let notes = self.notes.clone();
                let table_name = self.table_name.clone();
                let ctx = ctx.clone();

                let mut builder = RecordBatchReceiverStream::builder(self.output_schema.clone(), 1);
                let tx = builder.tx();
                builder.spawn(async move {
                    let scanner = service.open(node_id, open_request).await?;
                    if scanner.fragment_applied() {
                        drive_scanner(scanner, output_schema, tx).await
                    } else {
                        notes.add(format!(
                            "table '{table_name}' partition {partition_id}: scanner on node \
                             {node_id} did not apply the scan fragment, executing it on the \
                             coordinator"
                        ));
                        let raw = opened_scanner_stream(scanner, scan_schema);
                        let bound = bind_fragment_leaf(&template, raw)?;
                        let mut stream = bound.execute(0, ctx)?;
                        while let Some(item) = stream.next().await {
                            if tx.send(item).await.is_err() {
                                return Ok(());
                            }
                        }
                        Ok(())
                    }
                });
                Ok(builder.build())
            }
        }
    }
}

impl DisplayAs for PartitionedFragmentExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "PartitionedFragmentExec: table={}, partitions={}, pushed=[{}], output=[{}]",
                    self.table_name,
                    self.logical_partitions.len(),
                    self.pushed_operator_names().join(", "),
                    ProjectedColumns(&self.output_schema),
                )
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "table={}", self.table_name)?;
                writeln!(f, "partitions={}", self.logical_partitions.len())?;
                writeln!(f, "pushed=[{}]", self.pushed_operator_names().join(", "))?;
                writeln!(f, "output=[{}]", ProjectedColumns(&self.output_schema))
            }
        }
    }
}

impl ExecutionPlan for PartitionedFragmentExec {
    fn name(&self) -> &str {
        "PartitionedFragmentExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        new_children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if !new_children.is_empty() {
            return internal_err!("PartitionedFragmentExec does not support children");
        }
        Ok(self)
    }

    fn partition_statistics(
        &self,
        _partition: Option<usize>,
    ) -> datafusion::common::Result<Arc<Statistics>> {
        // the original scan statistics do not describe the fragment output
        Ok(Arc::new(Statistics::new_unknown(&self.output_schema)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

        let physical_partitions = self
            .logical_partitions
            .get(partition)
            .expect("partition exists")
            .physical_partitions
            .to_vec();

        let batch_size = context.session_config().batch_size();
        // Lazily create each physical partition's stream when the previous
        // one is exhausted, mirroring PartitionedExecutionPlan.
        let streams = stream::iter(physical_partitions)
            .map({
                let this = self.clone_for_execute();
                let elapsed_compute = baseline_metrics.elapsed_compute().clone();
                move |(partition_id, partition)| {
                    this.partition_stream(
                        partition_id,
                        partition.key_range,
                        batch_size,
                        elapsed_compute.clone(),
                        &context,
                    )
                }
            })
            .try_flatten();

        let metered = MeteredStream {
            inner: streams,
            baseline_metrics,
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.output_schema.clone(),
            metered,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl PartitionedFragmentExec {
    /// Cheap clone of the pieces `execute` needs inside its stream closure.
    fn clone_for_execute(&self) -> Arc<Self> {
        Arc::new(Self {
            template: self.template.clone(),
            encoded_fragment: self.encoded_fragment.clone(),
            logical_partitions: self.logical_partitions.clone(),
            scan_schema: self.scan_schema.clone(),
            predicate: self.predicate.clone(),
            limit: self.limit,
            manager: self.manager.clone(),
            table_name: self.table_name.clone(),
            output_schema: self.output_schema.clone(),
            properties: self.properties.clone(),
            notes: self.notes.clone(),
            metrics: self.metrics.clone(),
        })
    }
}
