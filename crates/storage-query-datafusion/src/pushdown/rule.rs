// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::physical_expr::expressions::{CastExpr, DynamicFilterPhysicalExpr, UnKnownColumn};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, InputOrderMode, PhysicalExpr};

use crate::notes::QueryNotes;
use crate::pushdown::exec::PartitionedFragmentExec;
use crate::pushdown::fragment::{FragmentLeafExec, encode_fragment};
use crate::query_options::RestateQueryOptions;
use crate::remote_query_scanner_manager::RemotePartitionsScanner;
use crate::table_providers::PartitionedExecutionPlan;

/// Physical optimizer rule that rewrites eligible
/// `[FilterExec|ProjectionExec]+` chains over partitioned table scans into
/// [`PartitionedFragmentExec`], pushing the chain ("scan fragment") to the
/// nodes hosting the partition data.
///
/// The rule is appended after DataFusion's default rules and therefore sees
/// the final plan shape; the replacement node advertises exactly the
/// properties of the chain it replaces, so no re-validation is required. It
/// only runs when `restate.pushdown_enabled` is set (query hint or config).
#[derive(Debug, Default)]
pub(crate) struct PushScanFragment;

impl PhysicalOptimizerRule for PushScanFragment {
    fn name(&self) -> &str {
        "restate_push_scan_fragment"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let Some(options) = config.extensions.get::<RestateQueryOptions>() else {
            return Ok(plan);
        };
        if !options.pushdown_enabled {
            return Ok(plan);
        }
        let notes = options.notes.clone();

        plan.transform_down(|node| try_rewrite(node, &notes))
            .map(|transformed| transformed.data)
    }
}

fn try_rewrite(
    node: Arc<dyn ExecutionPlan>,
    notes: &QueryNotes,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>, DataFusionError> {
    // an eligible chain may be topped by a partial aggregation:
    // AggregateExec(Partial) -> [FilterExec|ProjectionExec]* -> scan
    let mut chain: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
    let mut current = node.clone();
    let mut skipped_aggregation: Option<String> = None;
    if let Some(agg) = current.downcast_ref::<AggregateExec>() {
        if !matches!(agg.mode(), AggregateMode::Partial) {
            // Final/Single aggregations never sit on the scan chain we push;
            // keep descending to find the partial below.
            return Ok(Transformed::no(node));
        }
        match check_partial_aggregation(agg, &node) {
            Ok(()) => {
                chain.push(current.clone());
                current = current.children()[0].clone();
            }
            Err(reason) => {
                // the filter/projection chain below remains pushable on its
                // own (the coordinator-side aggregation consumes fragment
                // output, which equals its original input); remember the
                // reason and let descent handle the sub-chain
                skipped_aggregation = Some(reason);
                current = current.children()[0].clone();
            }
        }
    }

    // collect the [FilterExec|ProjectionExec]* part of the chain
    while current.downcast_ref::<FilterExec>().is_some()
        || current.downcast_ref::<ProjectionExec>().is_some()
    {
        chain.push(current.clone());
        let child = current.children()[0].clone();
        current = child;
    }

    let Some(scan) = current.downcast_ref::<PartitionedExecutionPlan<RemotePartitionsScanner>>()
    else {
        // not a chain ending in a distributed partitioned scan; keep
        // descending (there may be scans below joins etc.)
        return Ok(Transformed::no(node));
    };
    let table_name = scan.scanner().table_name().to_owned();

    if let Some(reason) = skipped_aggregation {
        notes.add(format!(
            "table '{table_name}': not pushing partial aggregation: {reason}"
        ));
        // descend so the filter/projection chain below the aggregation gets
        // its own chance to be pushed
        return Ok(Transformed::no(node));
    }

    if chain.is_empty() {
        // a bare scan: nothing to push. This is a leaf, so recursion ends
        // here either way.
        notes.add(format!(
            "table '{table_name}': scan has no filter/projection to push down"
        ));
        return Ok(Transformed::no(node));
    }

    // eligibility: every expression of every chain operator must be safely
    // executable on a remote node
    for op in &chain {
        if let Err(reason) = check_operator_expressions(op) {
            notes.add(format!(
                "table '{table_name}': not pushing scan fragment: {reason}"
            ));
            // the chain is linear down to the scan leaf; nothing below can
            // be pushed independently, so skip the subtree
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
    }

    // build the fragment template: the chain over a placeholder leaf
    let mut template: Arc<dyn ExecutionPlan> =
        Arc::new(FragmentLeafExec::new(scan.projected_schema().clone()));
    for op in chain.iter().rev() {
        template = op.clone().with_new_children(vec![template])?;
    }

    let encoded_fragment = match encode_fragment(&template) {
        Ok(fragment) => fragment,
        Err(e) => {
            notes.add(format!(
                "table '{table_name}': not pushing scan fragment: not serializable: {e}"
            ));
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
    };

    let pushed: Vec<&str> = chain.iter().map(|op| op.name()).collect();
    notes.add(format!(
        "table '{table_name}': pushing scan fragment [{}] down to partition scans",
        pushed.join(", ")
    ));

    let replacement = PartitionedFragmentExec::new(
        template,
        encoded_fragment,
        scan.logical_partitions().to_vec(),
        scan.projected_schema().clone(),
        scan.predicate().cloned(),
        scan.limit(),
        scan.scanner().manager().clone(),
        table_name,
        // the fragment output is exactly what the replaced chain top
        // produced, per stream, so its plan properties carry over
        node.properties().clone(),
        notes.clone(),
    );

    Ok(Transformed::new(
        Arc::new(replacement),
        true,
        TreeNodeRecursion::Jump,
    ))
}

/// Checks that a partial aggregation is safe to push down: its partial
/// states must merge correctly regardless of how the input rows are split
/// into (per-partition) streams, and all its expressions must be safe to
/// execute remotely. Returns a human-readable reason when it is not.
fn check_partial_aggregation(
    agg: &AggregateExec,
    node: &Arc<dyn ExecutionPlan>,
) -> Result<(), String> {
    if !matches!(agg.input_order_mode(), InputOrderMode::Linear) {
        return Err(format!(
            "aggregation exploits its input ordering ({:?})",
            agg.input_order_mode()
        ));
    }
    if agg.limit_options().is_some() {
        return Err("aggregation carries a group limit".to_owned());
    }
    if !agg.group_expr().is_single() {
        return Err("grouping sets are not supported".to_owned());
    }
    if node.properties().output_ordering().is_some() {
        // defensive: pushed-down execution changes per-stream row grouping,
        // which is only unobservable when no output ordering is advertised
        return Err("aggregation advertises an output ordering".to_owned());
    }
    for aggr in agg.aggr_expr() {
        if aggr.is_distinct() {
            return Err(format!("DISTINCT aggregate '{}'", aggr.name()));
        }
        if !aggr.order_bys().is_empty() {
            return Err(format!("order-sensitive aggregate '{}'", aggr.name()));
        }
        for expr in aggr.expressions() {
            check_remote_safe(&expr)?;
        }
    }
    for (expr, _name) in agg.group_expr().expr() {
        check_remote_safe(expr)?;
    }
    for filter in agg.filter_expr().iter().flatten() {
        check_remote_safe(filter)?;
    }
    Ok(())
}

/// Checks that all expressions of a chain operator are safe to execute
/// remotely. Returns a human-readable reason when they are not.
fn check_operator_expressions(op: &Arc<dyn ExecutionPlan>) -> Result<(), String> {
    let mut exprs: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
    if let Some(filter) = op.downcast_ref::<FilterExec>() {
        exprs.push(filter.predicate().clone());
    } else if let Some(projection) = op.downcast_ref::<ProjectionExec>() {
        exprs.extend(projection.expr().iter().map(|p| p.expr.clone()));
    } else if let Some(agg) = op.downcast_ref::<AggregateExec>() {
        // fully validated by check_partial_aggregation before entering the
        // chain
        debug_assert!(matches!(agg.mode(), AggregateMode::Partial));
        return Ok(());
    }

    for expr in exprs {
        check_remote_safe(&expr)?;
    }
    Ok(())
}

fn check_remote_safe(expr: &Arc<dyn PhysicalExpr>) -> Result<(), String> {
    if is_volatile(expr) {
        return Err(format!(
            "expression '{expr}' is volatile and would evaluate differently per node"
        ));
    }
    check_expression_tree(expr)
}

fn check_expression_tree(expr: &Arc<dyn PhysicalExpr>) -> Result<(), String> {
    let mut problem = None;
    expr.apply(|e| {
        if e.is::<DynamicFilterPhysicalExpr>() {
            problem = Some(format!(
                "expression '{expr}' contains a dynamic filter, which cannot be kept up to date \
                 remotely"
            ));
            return Ok(TreeNodeRecursion::Stop);
        }
        if e.is::<UnKnownColumn>() {
            problem = Some(format!("expression '{expr}' contains an unresolved column"));
            return Ok(TreeNodeRecursion::Stop);
        }
        // serialization drops CastOptions: the decoder reconstructs
        // CastExpr::new(.., None), which resolves to DataFusion's
        // DEFAULT_CAST_OPTIONS. Anything else (e.g. safe casts) would
        // silently change error-vs-null-on-failure semantics remotely.
        if let Some(cast) = e.downcast_ref::<CastExpr>()
            && cast.cast_options() != &datafusion::common::format::DEFAULT_CAST_OPTIONS
        {
            problem = Some(format!(
                "expression '{expr}' contains a cast with non-default options"
            ));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("infallible closure");

    match problem {
        Some(problem) => Err(problem),
        None => Ok(()),
    }
}
