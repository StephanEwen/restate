// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Scan fragment serialization and execution primitives.
//!
//! A *fragment* is a chain of physical operators (filters, projections and —
//! in a later phase — partial aggregations) that sits directly on top of a
//! partitioned table scan and can be executed wherever the scan rows are
//! produced. Fragments are serialized with `datafusion-proto`; the scan leaf
//! is represented by the custom [`FragmentLeafExec`] placeholder, encoded via
//! [`FragmentCodec`]. To execute a fragment, the leaf is *bound* to a record
//! batch stream (a local partition scan, or a remote plain scan when falling
//! back on the coordinator) with [`bind_fragment_leaf`].

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::internal_err;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use parking_lot::Mutex;

use restate_types::net::remote_query_scanner::RemoteQueryScannerFragment;

use crate::table_providers::ProjectedColumns;
use crate::{decode_schema, encode_schema};

/// Version of the scan fragment encoding.
///
/// Must be bumped on every change to the fragment format — including every
/// DataFusion upgrade, since `datafusion-proto` does not guarantee plan
/// compatibility across DataFusion versions. Scanners only apply fragments
/// whose version matches exactly and serve a plain scan otherwise.
pub(crate) const FRAGMENT_FORMAT_VERSION: u32 = 1;

/// Placeholder leaf of a fragment plan, standing in for the partition scan.
/// Never executed directly: bind it to an input stream with
/// [`bind_fragment_leaf`] first.
#[derive(Debug)]
pub(crate) struct FragmentLeafExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl FragmentLeafExec {
    pub(crate) fn new(schema: SchemaRef) -> Self {
        let properties = Arc::new(leaf_properties(&schema));
        Self { schema, properties }
    }
}

fn leaf_properties(schema: &SchemaRef) -> PlanProperties {
    PlanProperties::new(
        EquivalenceProperties::new(schema.clone()),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}

impl DisplayAs for FragmentLeafExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "FragmentLeafExec: projection=[{}]",
            ProjectedColumns(&self.schema)
        )
    }
}

impl ExecutionPlan for FragmentLeafExec {
    fn name(&self) -> &str {
        "FragmentLeafExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
            return internal_err!("FragmentLeafExec does not support children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        internal_err!("FragmentLeafExec must be bound to an input stream before execution")
    }
}

/// A fragment leaf bound to a concrete input stream. Executable exactly once,
/// for partition 0.
struct StreamLeafExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

impl std::fmt::Debug for StreamLeafExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamLeafExec")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for StreamLeafExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "StreamLeafExec")
    }
}

impl ExecutionPlan for StreamLeafExec {
    fn name(&self) -> &str {
        "StreamLeafExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
            return internal_err!("StreamLeafExec does not support children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("StreamLeafExec only has a single partition");
        }
        self.stream
            .lock()
            .take()
            .ok_or_else(|| DataFusionError::Internal("StreamLeafExec executed twice".to_owned()))
    }
}

/// Replaces the single [`FragmentLeafExec`] in `fragment` with the given
/// input stream, returning an executable plan. The stream's schema must match
/// the leaf's schema exactly.
pub(crate) fn bind_fragment_leaf(
    fragment: &Arc<dyn ExecutionPlan>,
    stream: SendableRecordBatchStream,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let mut slot = Some(stream);
    let bound = bind_recursively(fragment, &mut slot)?;
    if slot.is_some() {
        return internal_err!("fragment has no scan leaf");
    }
    Ok(bound)
}

fn bind_recursively(
    plan: &Arc<dyn ExecutionPlan>,
    slot: &mut Option<SendableRecordBatchStream>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    if let Some(leaf) = plan.downcast_ref::<FragmentLeafExec>() {
        let stream = slot
            .take()
            .ok_or_else(|| DataFusionError::Internal("fragment has multiple leaves".to_owned()))?;
        if stream.schema() != leaf.schema {
            return internal_err!(
                "fragment leaf schema does not match its input stream: {} vs {}",
                leaf.schema,
                stream.schema()
            );
        }
        return Ok(Arc::new(StreamLeafExec {
            schema: leaf.schema.clone(),
            properties: leaf.properties.clone(),
            stream: Mutex::new(Some(stream)),
        }));
    }

    let children = plan.children();
    if children.is_empty() {
        return Ok(plan.clone());
    }
    let new_children = children
        .into_iter()
        .map(|child| bind_recursively(child, slot))
        .collect::<Result<Vec<_>, _>>()?;
    plan.clone().with_new_children(new_children)
}

/// `datafusion-proto` extension codec handling the [`FragmentLeafExec`]
/// placeholder; all other plan nodes are covered by the built-in encoding.
#[derive(Debug)]
pub(crate) struct FragmentCodec;

impl PhysicalExtensionCodec for FragmentCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if !inputs.is_empty() {
            return internal_err!("FragmentLeafExec does not support children");
        }
        let schema = decode_schema(buf)
            .map_err(|e| DataFusionError::Internal(format!("bad fragment leaf schema: {e}")))?;
        Ok(Arc::new(FragmentLeafExec::new(Arc::new(schema))))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
    ) -> Result<(), DataFusionError> {
        let Some(leaf) = node.downcast_ref::<FragmentLeafExec>() else {
            return internal_err!(
                "fragment contains a plan node that cannot be serialized: {}",
                node.name()
            );
        };
        buf.extend_from_slice(&encode_schema(&leaf.schema));
        Ok(())
    }
}

/// Serializes a fragment template (a plan whose leaf is a
/// [`FragmentLeafExec`]) into its wire representation.
pub(crate) fn encode_fragment(
    template: &Arc<dyn ExecutionPlan>,
) -> Result<RemoteQueryScannerFragment, DataFusionError> {
    let serialized_plan = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        template.clone(),
        &FragmentCodec,
    )?;
    Ok(RemoteQueryScannerFragment {
        version: FRAGMENT_FORMAT_VERSION,
        serialized_plan: serialized_plan.to_vec(),
        output_schema_bytes: encode_schema(&template.schema()),
    })
}

/// Decodes and validates a fragment: the format version must match exactly
/// and the decoded plan must produce exactly the output schema the sender
/// declared. Any error means "do not apply the fragment, serve a plain scan".
pub(crate) fn decode_fragment(
    fragment: &RemoteQueryScannerFragment,
    ctx: &TaskContext,
) -> anyhow::Result<Arc<dyn ExecutionPlan>> {
    if fragment.version != FRAGMENT_FORMAT_VERSION {
        anyhow::bail!(
            "unsupported fragment format version {} (supported: {})",
            fragment.version,
            FRAGMENT_FORMAT_VERSION
        );
    }
    let plan = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &fragment.serialized_plan,
        ctx,
        &FragmentCodec,
    )?;
    let declared_schema = decode_schema(&fragment.output_schema_bytes)?;
    if plan.schema().as_ref() != &declared_schema {
        anyhow::bail!(
            "decoded fragment output schema diverges from the declared one: {} vs {}",
            plan.schema(),
            declared_schema
        );
    }
    Ok(plan)
}
