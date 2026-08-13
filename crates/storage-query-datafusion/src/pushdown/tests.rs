// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! SQL-level tests for scan fragment pushdown against a two-partition setup
//! where the second partition is "remote", served by a loopback scanner
//! simulating either an old (fragment-ignoring) or a new (fragment-executing)
//! scanner node. Results must be identical in all modes; the query notes
//! reveal which path was taken.

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use futures::StreamExt;

use restate_storage_api::Transaction;
use restate_storage_api::invocation_status_table::{
    CompletedInvocation, InvocationStatus, WriteInvocationStatusTable,
};
use restate_types::identifiers::{InvocationId, InvocationUuid, PartitionKey};

use crate::mocks::*;

/// Seeds two completed invocations per partition (partition keys at both ends
/// of the key space, matching `create_distributed`'s split).
async fn seed_both_partitions(engine: &mut MockQueryEngine) {
    for (store_idx, partition_key) in [(0, PartitionKey::MIN), (1, PartitionKey::MAX)] {
        let mut tx = engine.partition_store_at(store_idx).transaction();
        for i in 0..2u128 {
            let invocation_id = InvocationId::from_parts(
                partition_key,
                InvocationUuid::from_u128(u128::from(partition_key) + i + 1),
            );
            tx.put_invocation_status(
                &invocation_id,
                &InvocationStatus::Completed(CompletedInvocation::mock_neo()),
            )
            .unwrap();
        }
        tx.commit().await.unwrap();
    }
}

async fn run(engine: &MockQueryEngine, sql: &str) -> (String, Vec<String>) {
    let result = engine.execute(sql).await.unwrap();
    let batches: Vec<RecordBatch> = result
        .stream
        .collect::<Vec<datafusion::common::Result<RecordBatch>>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    let rendered = pretty_format_batches(&batches).unwrap().to_string();
    let notes = result
        .notes
        .snapshot()
        .into_iter()
        .map(|n| n.message)
        .collect();
    (rendered, notes)
}

/// Filter + computed projection (scalar function, cast, arithmetic) pushed
/// down, with the "remote" scanner executing fragments.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_with_fragment_executing_scanner() {
    let mut engine =
        MockQueryEngine::create_distributed(RemoteScannerMode::ExecutesFragments).await;
    seed_both_partitions(&mut engine).await;

    let query = "SELECT upper(target_service_name) AS svc, \
                        length(id) + CAST(1 AS BIGINT) AS idlen \
                 FROM sys_invocation_status WHERE status = 'completed' ORDER BY id";

    let (plain_rows, plain_notes) = run(&engine, query).await;
    assert!(plain_notes.is_empty());

    // without the hint the physical plan is untouched by the pushdown rule
    let (plain_explain, explain_notes) = run(&engine, &format!("EXPLAIN {query}")).await;
    assert!(
        plain_explain.contains("PartitionedExecutionPlan"),
        "hint-free plan must keep the plain scan: {plain_explain}"
    );
    assert!(
        !plain_explain.contains("PartitionedFragmentExec"),
        "hint-free plan must not be rewritten: {plain_explain}"
    );
    assert!(explain_notes.is_empty(), "got notes: {explain_notes:?}");

    let (pushed_rows, pushed_notes) = run(
        &engine,
        &format!(
            "/* q */ {}",
            query.replace("SELECT", "SELECT /*+ enable pushdown */",)
        ),
    )
    .await;

    // rows from both partitions, identical to the non-pushdown run:
    // 4 data rows + table borders/header = 8 rendered lines
    assert_eq!(pushed_rows, plain_rows);
    assert_eq!(plain_rows.lines().count(), 8, "rows: {plain_rows}");

    assert!(
        pushed_notes
            .iter()
            .any(|n| n.contains("pushing scan fragment")),
        "expected a pushdown note, got: {pushed_notes:?}"
    );
    assert!(
        !pushed_notes.iter().any(|n| n.contains("did not apply")),
        "fragment-executing scanner must not fall back, got: {pushed_notes:?}"
    );
}

/// The same query against an old scanner that ignores fragments: the
/// coordinator executes the fragment itself over the plain remote scan.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_falls_back_on_old_scanner() {
    let mut engine =
        MockQueryEngine::create_distributed(RemoteScannerMode::OldIgnoresFragments).await;
    seed_both_partitions(&mut engine).await;

    let query = "SELECT upper(target_service_name) AS svc \
                 FROM sys_invocation_status WHERE status = 'completed' ORDER BY id";

    let (plain_rows, _) = run(&engine, query).await;
    let (pushed_rows, pushed_notes) = run(
        &engine,
        &query.replace("SELECT", "SELECT /*+ enable pushdown */"),
    )
    .await;

    assert_eq!(pushed_rows, plain_rows);
    assert!(
        pushed_notes
            .iter()
            .any(|n| n.contains("pushing scan fragment")),
        "expected a pushdown note, got: {pushed_notes:?}"
    );
    // partition 1 is remote and old: it must have fallen back
    assert!(
        pushed_notes
            .iter()
            .any(|n| n.contains("did not apply the scan fragment")),
        "expected a fallback note, got: {pushed_notes:?}"
    );
}

/// Volatile expressions are not pushed down; the query still executes
/// normally and a note explains the bailout.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn volatile_expressions_are_not_pushed_down() {
    let mut engine =
        MockQueryEngine::create_distributed(RemoteScannerMode::ExecutesFragments).await;
    seed_both_partitions(&mut engine).await;

    let (rows, notes) = run(
        &engine,
        "SELECT /*+ enable pushdown */ id FROM sys_invocation_status \
         WHERE random() < 2.0 ORDER BY id",
    )
    .await;

    // random() < 2.0 is always true: all four rows come back
    assert_eq!(rows.matches("inv_").count(), 4, "rows: {rows}");
    assert!(
        notes
            .iter()
            .any(|n| n.contains("not pushing scan fragment") && n.contains("volatile")),
        "expected a volatile bailout note, got: {notes:?}"
    );
    assert!(!notes.iter().any(|n| n.contains("pushing scan fragment [")));
}

/// Plain aggregations (count/min/max/avg with filter and computed argument)
/// pushed down as partial-aggregation fragments; the coordinator only merges
/// partial states.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregation_pushdown() {
    let mut engine =
        MockQueryEngine::create_distributed(RemoteScannerMode::ExecutesFragments).await;
    seed_both_partitions(&mut engine).await;

    let query = "SELECT count(*) AS c, min(id) AS mn, max(id) AS mx, \
                        avg(length(id)) AS avg_len \
                 FROM sys_invocation_status WHERE status = 'completed'";

    let (plain_rows, _) = run(&engine, query).await;
    let (pushed_rows, pushed_notes) = run(
        &engine,
        &query.replace("SELECT", "SELECT /*+ enable pushdown */"),
    )
    .await;

    assert_eq!(pushed_rows, plain_rows);
    assert!(plain_rows.contains(" 4 "), "count must be 4: {plain_rows}");
    assert!(
        pushed_notes
            .iter()
            .any(|n| n.contains("pushing scan fragment") && n.contains("AggregateExec")),
        "expected an aggregation pushdown note, got: {pushed_notes:?}"
    );
    assert!(!pushed_notes.iter().any(|n| n.contains("did not apply")));
}

/// GROUP BY pushed down: partial per-group states are computed on the
/// scanners and merged by the coordinator's final aggregation.
async fn group_by_pushdown(mode: RemoteScannerMode) {
    let mut engine = MockQueryEngine::create_distributed(mode).await;
    seed_both_partitions(&mut engine).await;

    let query = "SELECT target_service_name AS svc, count(*) AS c \
                 FROM sys_invocation_status GROUP BY target_service_name ORDER BY 1";

    let (plain_rows, _) = run(&engine, query).await;
    let (pushed_rows, pushed_notes) = run(
        &engine,
        &query.replace("SELECT", "SELECT /*+ enable pushdown */"),
    )
    .await;

    assert_eq!(pushed_rows, plain_rows, "mode {mode:?}");
    assert!(
        pushed_notes
            .iter()
            .any(|n| n.contains("pushing scan fragment") && n.contains("AggregateExec")),
        "mode {mode:?}: expected an aggregation pushdown note, got: {pushed_notes:?}"
    );
    if mode == RemoteScannerMode::OldIgnoresFragments {
        assert!(
            pushed_notes
                .iter()
                .any(|n| n.contains("did not apply the scan fragment")),
            "mode {mode:?}: expected a fallback note, got: {pushed_notes:?}"
        );
    }
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_by_pushdown_with_fragment_executing_scanner() {
    group_by_pushdown(RemoteScannerMode::ExecutesFragments).await;
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_by_pushdown_falls_back_on_old_scanner() {
    group_by_pushdown(RemoteScannerMode::OldIgnoresFragments).await;
}

/// DISTINCT aggregates: results stay correct with the hint regardless of the
/// push decision.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn distinct_aggregates_stay_correct() {
    let mut engine =
        MockQueryEngine::create_distributed(RemoteScannerMode::ExecutesFragments).await;
    seed_both_partitions(&mut engine).await;

    let query = "SELECT count(DISTINCT target_service_name) AS c FROM sys_invocation_status";
    let (plain_rows, _) = run(&engine, query).await;
    let (pushed_rows, _) = run(
        &engine,
        &query.replace("SELECT", "SELECT /*+ enable pushdown */"),
    )
    .await;
    assert_eq!(pushed_rows, plain_rows);
}
