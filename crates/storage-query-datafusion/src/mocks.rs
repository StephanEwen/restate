// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DataFusionError;

use googletest::matcher::{Matcher, MatcherResult};
use serde_json::Value;

use restate_metadata_store::MetadataStoreClient;
use restate_partition_store::{PartitionStore, PartitionStoreManager};
use restate_rocksdb::RocksDbManager;
use restate_types::NodeId;
use restate_types::config::QueryEngineOptions;
use restate_types::deployment::{DeploymentAddress, Headers};
use restate_types::errors::GenericError;
use restate_types::identifiers::{DeploymentId, PartitionId, ServiceRevision};
use restate_types::live::Live;
use restate_types::net::address::{AdvertisedAddress, HttpIngressPort};
use restate_types::net::remote_query_scanner::RemoteQueryScannerOpen;
use restate_types::partition_table::Partition;
use restate_types::schema::deployment::test_util::MockDeploymentMetadataRegistry;
use restate_types::schema::deployment::{Deployment, DeploymentResolver};
use restate_types::schema::service::test_util::MockServiceMetadataResolver;
use restate_types::schema::service::{ServiceMetadata, ServiceMetadataResolver};
use restate_types::sharding::KeyRange;
use restate_worker_api::invoker::{InvocationStatusReport, StatusHandle};
use restate_worker_api::{SchedulerStatusEntry, UserLimitCounterEntry};

use super::context::QueryContext;
use crate::context::{PartitionLeaderStatusHandle, SelectPartitions};
use crate::remote_query_scanner_client::{OpenedScanner, RemoteScannerService};
use crate::remote_query_scanner_manager::{
    PartitionLocation, PartitionLocator, RemoteScannerManager,
};

#[derive(Debug, Clone, Default)]
pub struct MockStatusHandle(Vec<InvocationStatusReport>);

impl MockStatusHandle {
    pub fn with(mut self, invocation_status_report: InvocationStatusReport) -> Self {
        self.0.push(invocation_status_report);
        self
    }
}

impl StatusHandle for MockStatusHandle {
    type Iterator = std::vec::IntoIter<InvocationStatusReport>;

    async fn read_status(&self, _keys: KeyRange) -> Self::Iterator {
        self.0.clone().into_iter()
    }
}

#[derive(Default, Clone, Debug)]
pub(crate) struct MockSchemas(
    pub(crate) MockServiceMetadataResolver,
    pub(crate) MockDeploymentMetadataRegistry,
);

impl ServiceMetadataResolver for MockSchemas {
    fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
        self.0.resolve_latest_service(service_name)
    }

    fn resolve_latest_service_openapi(
        &self,
        _: impl AsRef<str>,
        _ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<Value> {
        todo!()
    }

    fn list_services(&self) -> Vec<ServiceMetadata> {
        self.0.list_services()
    }

    fn list_service_names(&self) -> Vec<String> {
        self.0.list_service_names()
    }
}

impl PartitionLeaderStatusHandle for MockStatusHandle {
    type SchedulerStatus = SchedulerStatusEntry;
    type SchedulerStatusIterator = std::iter::Empty<Self::SchedulerStatus>;

    type UserLimitCounter = UserLimitCounterEntry;
    type UserLimitCounterIterator = std::iter::Empty<Self::UserLimitCounter>;

    fn read_scheduler_status(
        &self,
        _keys: KeyRange,
    ) -> impl Future<Output = Self::SchedulerStatusIterator> + Send {
        std::future::ready(std::iter::empty())
    }

    fn read_user_limit_counters(
        &self,
        _keys: KeyRange,
    ) -> impl Future<Output = Self::UserLimitCounterIterator> + Send {
        std::future::ready(std::iter::empty())
    }
}

impl DeploymentResolver for MockSchemas {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        self.1.resolve_latest_deployment_for_service(service_name)
    }

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        self.1
            .find_deployment(deployment_address, additional_headers)
    }

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
        self.1.get_deployment(deployment_id)
    }

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        self.1.get_deployment_and_services(deployment_id)
    }

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        self.1.get_deployments()
    }
}

#[derive(Clone, Debug)]
struct MockPartitionSelector;

#[async_trait]
impl SelectPartitions for MockPartitionSelector {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        let id = PartitionId::MIN;
        let partition = Partition::new(id, KeyRange::FULL);
        Ok(vec![(id, partition)])
    }
}

#[allow(dead_code)]
pub(crate) struct MockQueryEngine {
    manager: Arc<PartitionStoreManager>,
    stores: Vec<PartitionStore>,
    query_context: QueryContext,
}

#[derive(Debug)]
struct NoopSvc;

#[async_trait]
impl RemoteScannerService for NoopSvc {
    async fn open(
        &self,
        _peer: NodeId,
        _req: RemoteQueryScannerOpen,
    ) -> Result<Box<dyn OpenedScanner>, DataFusionError> {
        panic!("remote service should not be used")
    }
}

struct AlwaysLocalPartitionLocator;

impl PartitionLocator for AlwaysLocalPartitionLocator {
    fn get_partition_target_node(
        &self,
        _partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

/// How the loopback "remote" scanner service behaves, simulating scanner
/// nodes of different versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemoteScannerMode {
    /// Simulates a pre-fragment scanner: the fragment field is ignored and a
    /// plain scan is served (`fragment_applied = false`), like an old node
    /// whose bilrost decoder skips the unknown field.
    OldIgnoresFragments,
    /// Simulates a fragment-capable scanner: decodes, validates, and executes
    /// the fragment over the local scan, like the real `ScannerTask`.
    ExecutesFragments,
}

/// In-memory `RemoteScannerService` that serves "remote" partitions from the
/// local partition store, exercising the real fragment decode/bind/execute
/// path and the real Arrow IPC batch encoding.
#[derive(Debug)]
pub(crate) struct LoopbackSvc {
    mode: RemoteScannerMode,
    // set after the manager/context exist (they depend on this service)
    wired: std::sync::OnceLock<(
        RemoteScannerManager,
        Arc<datafusion::execution::TaskContext>,
    )>,
}

impl LoopbackSvc {
    fn new(mode: RemoteScannerMode) -> Self {
        Self {
            mode,
            wired: std::sync::OnceLock::new(),
        }
    }
}

struct LoopbackScanner {
    fragment_applied: bool,
    stream: datafusion::execution::SendableRecordBatchStream,
}

impl Debug for LoopbackScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoopbackScanner")
            .field("fragment_applied", &self.fragment_applied)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl OpenedScanner for LoopbackScanner {
    fn fragment_applied(&self) -> bool {
        self.fragment_applied
    }

    async fn next_batch(
        &mut self,
        _next_predicate: Option<
            restate_types::net::remote_query_scanner::RemoteQueryScannerPredicate,
        >,
    ) -> Result<
        restate_types::net::remote_query_scanner::RemoteQueryScannerNextResult,
        DataFusionError,
    > {
        use futures::StreamExt;
        use restate_types::net::remote_query_scanner::{
            RemoteQueryScannerNextResult, ScannerBatch, ScannerFailure, ScannerId,
        };
        let scanner_id = ScannerId(restate_types::GenerationalNodeId::new(0, 0), 0);
        match self.stream.next().await {
            Some(Ok(batch)) => Ok(RemoteQueryScannerNextResult::NextBatch(ScannerBatch {
                scanner_id,
                record_batch: crate::encode_record_batch(&self.stream.schema(), batch)?,
            })),
            Some(Err(e)) => Ok(RemoteQueryScannerNextResult::Failure(ScannerFailure {
                scanner_id,
                message: e.to_string(),
            })),
            None => Ok(RemoteQueryScannerNextResult::NoMoreRecords(scanner_id)),
        }
    }

    fn forget(self: Box<Self>) {}
}

#[async_trait]
impl RemoteScannerService for LoopbackSvc {
    async fn open(
        &self,
        _peer: NodeId,
        req: RemoteQueryScannerOpen,
    ) -> Result<Box<dyn OpenedScanner>, DataFusionError> {
        use datafusion::physical_plan::metrics::Time;

        let (manager, task_ctx) = self.wired.get().expect("LoopbackSvc must be wired");
        let schema = Arc::new(
            crate::decode_schema(&req.projection_schema_bytes)
                .map_err(|e| DataFusionError::External(e.into()))?,
        );
        let predicate = req
            .predicate
            .as_ref()
            .map(|p| crate::decode_expr(task_ctx, &schema, &p.serialized_physical_expression))
            .transpose()?;
        let scanner = manager
            .local_partition_scanner(&req.table)
            .expect("table scanner registered");
        let raw_scan = || {
            scanner
                .scan_partition(
                    req.partition_id,
                    req.range,
                    schema.clone(),
                    predicate.clone(),
                    usize::try_from(req.batch_size).unwrap(),
                    req.limit.map(|l| usize::try_from(l).unwrap()),
                    Time::new(),
                )
                .map_err(|e| DataFusionError::External(e.into()))
        };

        match (&self.mode, &req.fragment) {
            (RemoteScannerMode::OldIgnoresFragments, _) | (_, None) => {
                Ok(Box::new(LoopbackScanner {
                    fragment_applied: false,
                    stream: raw_scan()?,
                }))
            }
            (RemoteScannerMode::ExecutesFragments, Some(fragment)) => {
                // the same steps the real ScannerTask performs
                let applied = crate::pushdown::fragment::decode_fragment(fragment, task_ctx)
                    .map_err(|e| DataFusionError::External(e.into()))
                    .and_then(|plan| {
                        let bound =
                            crate::pushdown::fragment::bind_fragment_leaf(&plan, raw_scan()?)?;
                        bound.execute(0, task_ctx.clone())
                    });
                match applied {
                    Ok(stream) => Ok(Box::new(LoopbackScanner {
                        fragment_applied: true,
                        stream,
                    })),
                    Err(_) => Ok(Box::new(LoopbackScanner {
                        fragment_applied: false,
                        stream: raw_scan()?,
                    })),
                }
            }
        }
    }
}

/// Locator sending the first partition to the local node and everything else
/// to a fake remote node served by [`LoopbackSvc`].
struct FirstPartitionLocalLocator;

impl PartitionLocator for FirstPartitionLocalLocator {
    fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        if partition_id == PartitionId::MIN {
            Ok(PartitionLocation::Local)
        } else {
            Ok(PartitionLocation::Remote {
                node_id: NodeId::new_generational(2, 1),
            })
        }
    }
}

#[derive(Clone, Debug)]
struct MockMultiPartitionSelector(Vec<(PartitionId, Partition)>);

#[async_trait]
impl SelectPartitions for MockMultiPartitionSelector {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(self.0.clone())
    }
}

impl MockQueryEngine {
    pub async fn create_with(
        status: impl PartitionLeaderStatusHandle<
            SchedulerStatus = SchedulerStatusEntry,
            UserLimitCounter = UserLimitCounterEntry,
        >,
        schemas: impl DeploymentResolver
        + ServiceMetadataResolver
        + Send
        + Sync
        + Debug
        + Clone
        + 'static,
    ) -> Self {
        // Prepare Rocksdb
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true)
            .await
            .expect("DB creation succeeds");
        let partition_store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();

        // Matches MockPartitionSelector's single partition
        Self {
            manager: manager.clone(),
            stores: vec![partition_store],
            query_context: QueryContext::with_user_tables(
                &QueryEngineOptions::default(),
                MockPartitionSelector,
                manager,
                Some(status),
                Live::from_value(schemas),
                RemoteScannerManager::new(
                    Arc::new(NoopSvc),
                    Arc::new(AlwaysLocalPartitionLocator) as Arc<dyn PartitionLocator>,
                    // The mock locator always returns `Local`, so the manager
                    // never invokes `allocate_scanner_id` and never reads
                    // `my_node_id`. A blank Metadata is sufficient here.
                    restate_core::MetadataBuilder::default().to_metadata(),
                ),
                MetadataStoreClient::new_in_memory(),
                None,
            )
            .await
            .unwrap(),
        }
    }

    pub async fn create() -> Self {
        Self::create_with(MockStatusHandle::default(), MockSchemas::default()).await
    }

    /// Creates an engine with two partitions splitting the key space: the
    /// first is local, the second is "remote", served by a [`LoopbackSvc`]
    /// in the given mode. Exercises the distributed scan paths (fragment
    /// pushdown and fallback) without networking.
    pub async fn create_distributed(mode: RemoteScannerMode) -> Self {
        use restate_types::identifiers::PartitionKey;

        // Provides Metadata with my_node_id set, needed for scanner-id
        // allocation on the "coordinator".
        let env = restate_core::TestCoreEnv::create_with_single_node(1, 1).await;

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true)
            .await
            .expect("DB creation succeeds");

        let mid = PartitionKey::MAX / 2;
        let partitions = vec![
            (
                PartitionId::MIN,
                Partition::new(PartitionId::MIN, KeyRange::new(PartitionKey::MIN, mid)),
            ),
            (
                PartitionId::from(1),
                Partition::new(
                    PartitionId::from(1),
                    KeyRange::new(mid + 1, PartitionKey::MAX),
                ),
            ),
        ];

        let mut stores = Vec::new();
        for (_, partition) in &partitions {
            stores.push(manager.open(partition, None).await.unwrap());
        }

        let svc = Arc::new(LoopbackSvc::new(mode));
        let remote_scanner_manager = RemoteScannerManager::new(
            svc.clone(),
            Arc::new(FirstPartitionLocalLocator) as Arc<dyn PartitionLocator>,
            env.metadata.clone(),
        );

        let mut options = QueryEngineOptions::default();
        // one datafusion partition per restate partition: keeps the plan free
        // of round-robin repartitions between the scan and the operators
        // above it, which would otherwise break the pushdown chain
        options.datafusion_options.insert(
            "datafusion.execution.target_partitions".to_owned(),
            "2".to_owned(),
        );

        let query_context = QueryContext::with_user_tables(
            &options,
            MockMultiPartitionSelector(partitions),
            manager.clone(),
            Some(MockStatusHandle::default()),
            Live::from_value(MockSchemas::default()),
            remote_scanner_manager.clone(),
            MetadataStoreClient::new_in_memory(),
            None,
        )
        .await
        .unwrap();

        svc.wired
            .set((remote_scanner_manager, query_context.task_ctx()))
            .expect("wired once");

        Self {
            manager,
            stores,
            query_context,
        }
    }

    pub fn partition_store(&mut self) -> &mut PartitionStore {
        &mut self.stores[0]
    }

    /// The store of the n-th partition (see `create_distributed`).
    #[allow(dead_code)]
    pub fn partition_store_at(&mut self, idx: usize) -> &mut PartitionStore {
        &mut self.stores[idx]
    }

    pub async fn execute(
        &self,
        sql: impl AsRef<str> + Send,
    ) -> Result<crate::context::QueryResult, crate::context::QueryError> {
        self.query_context.execute(sql.as_ref()).await
    }
}

// --- Matchers for rows
struct RecordBatchRowNamedColumnMatcher<InnerMatcher, F, T> {
    row: usize,
    column: String,
    f: F,
    t_data: PhantomData<T>,
    inner: InnerMatcher,
}

impl<InnerMatcher, F, T> Matcher for RecordBatchRowNamedColumnMatcher<InnerMatcher, F, T>
where
    F: Fn(&ArrayRef, usize) -> Option<T>,
    InnerMatcher: Matcher<ActualT = T>,
{
    type ActualT = RecordBatch;

    fn matches(&self, actual: &Self::ActualT) -> MatcherResult {
        let column = actual.column_by_name(&self.column);
        if column.is_none() {
            return MatcherResult::NoMatch;
        }

        if let Some(val) = (self.f)(column.unwrap(), self.row) {
            self.inner.matches(&val)
        } else {
            MatcherResult::NoMatch
        }
    }

    fn describe(&self, matcher_result: MatcherResult) -> String {
        match matcher_result {
            MatcherResult::Match => format!(
                "contains row {} and column '{}' which {:?}",
                self.row,
                self.column,
                self.inner.describe(MatcherResult::Match)
            ),
            MatcherResult::NoMatch => format!(
                "doesn't contain row {} and column '{}' which {:?}",
                self.row,
                self.column,
                self.inner.describe(MatcherResult::NoMatch)
            ),
        }
    }
}

pub fn row_column_matcher<T>(
    row: usize,
    column: &str,
    extractor: impl Fn(&ArrayRef, usize) -> Option<T>,
    inner: impl Matcher<ActualT = T>,
) -> impl Matcher<ActualT = RecordBatch> {
    RecordBatchRowNamedColumnMatcher {
        row,
        column: column.to_string(),
        f: extractor,
        inner,
        t_data: Default::default(),
    }
}

#[macro_export]
macro_rules! row {
    ($idx:expr, {$($column:literal => $arrayty:ty: $matcher:expr),* $(,)?}) => {
        googletest::prelude::all!(
            $(
                $crate::mocks::row_column_matcher($idx, $column, |column, row| {
                    use datafusion::arrow::array::Array;

                    let column = column.as_any().downcast_ref::<$arrayty>()
                        .expect(concat!("Downcast ref to ", stringify!($arrayty)));
                    if (column.len() <= row) {
                        return None
                    }

                    Some(column.value(row).to_owned())
                }, $matcher)
            ),*
        )
    };
}
