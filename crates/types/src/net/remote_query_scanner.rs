// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::{Display, Formatter};

use super::ServiceTag;
use crate::GenerationalNodeId;
use crate::identifiers::PartitionId;
use crate::net::{bilrost_wire_codec, define_rpc, define_service};

pub struct RemoteDataFusionService;
define_service! {
    @service = RemoteDataFusionService,
    @tag = ServiceTag::RemoteDataFusionService,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, bilrost::Message,
)]
pub struct ScannerId(#[bilrost(1)] pub GenerationalNodeId, #[bilrost(2)] pub u64);

impl Display for ScannerId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!("ScannerId({}, {})", self.0, self.1))
    }
}

// ----- open scanner -----

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerOpen {
    #[bilrost(1)]
    pub partition_id: PartitionId,
    #[bilrost(2)]
    pub range: crate::sharding::KeyRange,
    #[bilrost(3)]
    pub table: String,
    #[bilrost(tag(4), encoding(plainbytes))]
    pub projection_schema_bytes: Vec<u8>,
    #[bilrost(tag(5))]
    #[serde(default)]
    pub limit: Option<u64>,
    #[bilrost(tag(6))]
    #[serde(default = "default_batch_size")]
    pub batch_size: u64,
    #[bilrost(tag(7))]
    #[serde(default)]
    pub predicate: Option<RemoteQueryScannerPredicate>,
    /// Scanner id allocated by the caller; the server adopts this id rather than
    /// minting its own, which lets clients pipeline the first `Next` immediately
    /// after `Open` without waiting for the open reply.
    ///
    /// **Since v1.7**
    ///
    /// todo: make required in v1.8
    #[bilrost(tag(8))]
    pub scanner_id: Option<ScannerId>,
    /// Optional physical plan fragment for the scanner to execute on top of
    /// the partition scan (scan fragment pushdown). When set, a scanner that
    /// supports the fragment's format version executes it and streams the
    /// fragment's output batches instead of raw scan rows, acknowledging via
    /// [`RemoteQueryScannerOpened::FragmentSuccess`]. Scanners that do not
    /// understand this field (pre-v1.8) or do not support the version ignore
    /// it and serve a plain scan; the caller detects this through the
    /// [`RemoteQueryScannerOpened::Success`] reply (no fragment ack) and
    /// executes the fragment itself over the returned rows.
    ///
    /// **Since v1.8**
    #[bilrost(tag(9))]
    #[serde(default)]
    pub fragment: Option<RemoteQueryScannerFragment>,
}

fn default_batch_size() -> u64 {
    64
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerPredicate {
    // We ship the expression passed to scan() over the wire to filter records before sending
    // them back
    // see `encode_expr` / `decode_expr` in storage-query-datafusion/src/lib.rs
    #[bilrost(tag(1), encoding(plainbytes))]
    pub serialized_physical_expression: Vec<u8>,
}

/// A physical plan fragment to execute on the scanner, directly on top of the
/// partition scan. See `RemoteQueryScannerOpen::fragment`.
///
/// **Since v1.8**
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerFragment {
    /// Version of the fragment encoding. Bumped on any change to the
    /// fragment format, including DataFusion upgrades: `datafusion-proto`
    /// does not guarantee plan compatibility across DataFusion versions, so
    /// a scanner must only apply fragments whose version it matches exactly.
    #[bilrost(1)]
    pub version: u32,
    /// `datafusion-proto` serialized `PhysicalPlanNode` with a Restate
    /// extension codec for the scan leaf.
    #[bilrost(tag(2), encoding(plainbytes))]
    pub serialized_plan: Vec<u8>,
    /// Arrow IPC schema of the fragment's output. The scanner must verify
    /// its decoded fragment produces exactly this schema before applying it.
    #[bilrost(tag(3), encoding(plainbytes))]
    pub output_schema_bytes: Vec<u8>,
}

/// Reply payload acknowledging that the scanner understood a fragment-bearing
/// open request. `fragment_applied` tells the caller whether batches will be
/// fragment output (`true`) or plain scan rows (`false`, e.g. the scanner
/// failed to decode the fragment or the format version did not match).
///
/// **Since v1.8**
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message,
)]
pub struct FragmentOpened {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
    #[bilrost(2)]
    pub fragment_applied: bool,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    bilrost::Message,
    bilrost::Oneof,
)]
pub enum RemoteQueryScannerOpened {
    Failure,
    #[bilrost(1)]
    Success {
        // Client must use this scanner_id for all scanner operations.
        // It can be different from the client minted scanner-id in v1.7
        scanner_id: ScannerId,
    },
    /// Reply to a fragment-bearing open request from a scanner that
    /// understands fragments. Servers must only use this variant when the
    /// request carried a fragment: callers that never send fragments
    /// (pre-v1.8) never have to decode it.
    ///
    /// **Since v1.8**
    #[bilrost(2)]
    FragmentSuccess(FragmentOpened),
}

// ----- next batch -----

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerNext {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
    #[bilrost(tag(2))]
    #[serde(default)]
    pub next_predicate: Option<RemoteQueryScannerPredicate>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct ScannerBatch {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
    #[bilrost(tag(2), encoding(plainbytes))]
    pub record_batch: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct ScannerFailure {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
    #[bilrost(2)]
    pub message: String,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    bilrost::Message,
    bilrost::Oneof,
)]
pub enum RemoteQueryScannerNextResult {
    Unknown,
    #[bilrost(1)]
    NextBatch(ScannerBatch),
    #[bilrost(2)]
    Failure(ScannerFailure),
    #[bilrost(3)]
    NoMoreRecords(ScannerId),
    #[bilrost(4)]
    NoSuchScanner(ScannerId),
}

// ----- close scanner -----

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerClose {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct RemoteQueryScannerClosed {
    #[bilrost(1)]
    pub scanner_id: ScannerId,
}

// ----- RemoteScanner API API -----

// Scan
define_rpc! {
    @request = RemoteQueryScannerOpen,
    @response = RemoteQueryScannerOpened,
    @service = RemoteDataFusionService,
}

bilrost_wire_codec!(RemoteQueryScannerOpen);
bilrost_wire_codec!(RemoteQueryScannerOpened);

define_rpc! {
    @request = RemoteQueryScannerNext,
    @response = RemoteQueryScannerNextResult,
    @service = RemoteDataFusionService,
}
bilrost_wire_codec!(RemoteQueryScannerNext);
bilrost_wire_codec!(RemoteQueryScannerNextResult);

define_rpc! {
    @request = RemoteQueryScannerClose,
    @response = RemoteQueryScannerClosed,
    @service = RemoteDataFusionService,
}
bilrost_wire_codec!(RemoteQueryScannerClose);
bilrost_wire_codec!(RemoteQueryScannerClosed);

#[cfg(test)]
mod test {

    use serde::Deserialize;

    use crate::{
        GenerationalNodeId,
        net::remote_query_scanner::{ScannerBatch, ScannerFailure, ScannerId},
    };

    /// Wire-compatibility tests between the v1.7 message shapes (before the
    /// scan-fragment extension) and the current ones, covering all four
    /// old/new coordinator x old/new scanner combinations at message level.
    mod fragment_wire_compat {
        use bilrost::{Message as _, OwnedMessage as _};

        use super::super::*;
        use crate::GenerationalNodeId;
        use crate::identifiers::PartitionId;
        use crate::sharding::KeyRange;

        /// Replica of the pre-v1.8 `RemoteQueryScannerOpen` wire shape.
        #[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
        struct V17Open {
            #[bilrost(1)]
            partition_id: PartitionId,
            #[bilrost(2)]
            range: KeyRange,
            #[bilrost(3)]
            table: String,
            #[bilrost(tag(4), encoding(plainbytes))]
            projection_schema_bytes: Vec<u8>,
            #[bilrost(tag(5))]
            limit: Option<u64>,
            #[bilrost(tag(6))]
            batch_size: u64,
            #[bilrost(tag(7))]
            predicate: Option<RemoteQueryScannerPredicate>,
            #[bilrost(tag(8))]
            scanner_id: Option<ScannerId>,
        }

        /// Replica of the pre-v1.8 `RemoteQueryScannerOpened` wire shape.
        #[derive(Debug, Clone, PartialEq, Eq, bilrost::Message, bilrost::Oneof)]
        enum V17Opened {
            Failure,
            #[bilrost(1)]
            Success {
                scanner_id: ScannerId,
            },
        }

        fn new_open(fragment: Option<RemoteQueryScannerFragment>) -> RemoteQueryScannerOpen {
            RemoteQueryScannerOpen {
                partition_id: PartitionId::from(7u16),
                range: KeyRange::FULL,
                table: "sys_vqueue_meta".to_owned(),
                projection_schema_bytes: vec![1, 2, 3],
                limit: Some(42),
                batch_size: 128,
                predicate: Some(RemoteQueryScannerPredicate {
                    serialized_physical_expression: vec![9, 9],
                }),
                scanner_id: Some(ScannerId(GenerationalNodeId::new(1, 2), 3)),
                fragment,
            }
        }

        #[test]
        fn new_coordinator_to_old_scanner_ignores_fragment() {
            // a fragment-bearing open decoded by an old scanner: the unknown
            // field is ignored and every pre-existing field is preserved, so
            // the old scanner serves exactly the plain scan the coordinator
            // falls back to.
            let open = new_open(Some(RemoteQueryScannerFragment {
                version: 1,
                serialized_plan: vec![1; 64],
                output_schema_bytes: vec![2; 32],
            }));
            let bytes = open.encode_fast().into_vec();
            let old = V17Open::decode(bytes.as_slice()).expect("old scanner must decode");
            assert_eq!(old.partition_id, open.partition_id);
            assert_eq!(old.range, open.range);
            assert_eq!(old.table, open.table);
            assert_eq!(old.projection_schema_bytes, open.projection_schema_bytes);
            assert_eq!(old.limit, open.limit);
            assert_eq!(old.batch_size, open.batch_size);
            assert_eq!(old.predicate, open.predicate);
            assert_eq!(old.scanner_id, open.scanner_id);
        }

        #[test]
        fn old_coordinator_to_new_scanner_has_no_fragment() {
            let open = new_open(None);
            let old = V17Open {
                partition_id: open.partition_id,
                range: open.range,
                table: open.table.clone(),
                projection_schema_bytes: open.projection_schema_bytes.clone(),
                limit: open.limit,
                batch_size: open.batch_size,
                predicate: open.predicate.clone(),
                scanner_id: open.scanner_id,
            };
            let bytes = old.encode_fast().into_vec();
            let decoded =
                RemoteQueryScannerOpen::decode(bytes.as_slice()).expect("new scanner must decode");
            assert_eq!(decoded, open);

            // and in reverse: a fragment-free open from a new coordinator is
            // byte-identical to the v1.7 encoding — queries that don't opt
            // into pushdown leave the wire bytes unchanged.
            assert_eq!(open.encode_fast().into_vec(), bytes);
        }

        #[test]
        fn opened_reply_compat_both_directions() {
            let scanner_id = ScannerId(GenerationalNodeId::new(5, 6), 7);

            // old scanner replying Success to a new coordinator
            let bytes = V17Opened::Success { scanner_id }.encode_fast().into_vec();
            assert_eq!(
                RemoteQueryScannerOpened::decode(bytes.as_slice()).unwrap(),
                RemoteQueryScannerOpened::Success { scanner_id }
            );

            // new scanner replying Success (no-fragment request) to an old coordinator
            let bytes = RemoteQueryScannerOpened::Success { scanner_id }
                .encode_fast()
                .into_vec();
            assert_eq!(
                V17Opened::decode(bytes.as_slice()).unwrap(),
                V17Opened::Success { scanner_id }
            );

            // failure representation unchanged in both directions
            let bytes = RemoteQueryScannerOpened::Failure.encode_fast().into_vec();
            assert_eq!(
                V17Opened::decode(bytes.as_slice()).unwrap(),
                V17Opened::Failure
            );

            // FragmentSuccess round-trips through the new type (only ever sent
            // in reply to fragment-bearing requests, which old coordinators
            // never produce)
            let reply = RemoteQueryScannerOpened::FragmentSuccess(FragmentOpened {
                scanner_id,
                fragment_applied: true,
            });
            let bytes = reply.encode_fast().into_vec();
            assert_eq!(
                RemoteQueryScannerOpened::decode(bytes.as_slice()).unwrap(),
                reply
            );
        }
    }

    // V1/flexbuffers scanner next result type.
    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub enum RemoteQueryScannerNextResult {
        NextBatch {
            scanner_id: ScannerId,
            record_batch: Vec<u8>,
        },
        Failure {
            scanner_id: ScannerId,
            message: String,
        },
        NoMoreRecords(ScannerId),
        NoSuchScanner(ScannerId),
    }

    #[test]
    fn backward_compatibility() {
        let scanner_id = ScannerId(GenerationalNodeId::new(10, 20), 100);
        let batch = vec![1, 2, 3, 4];
        let v2 = super::RemoteQueryScannerNextResult::NextBatch(ScannerBatch {
            scanner_id,
            record_batch: batch.clone(),
        });

        let bytes = flexbuffers::to_vec(&v2).expect("to serialize");

        let v1: RemoteQueryScannerNextResult =
            flexbuffers::from_slice(&bytes).expect("to deserialize");

        assert!(
            matches!(v1, RemoteQueryScannerNextResult::NextBatch { scanner_id: id, record_batch} if id == scanner_id && batch == record_batch )
        );

        let v2 = super::RemoteQueryScannerNextResult::Failure(ScannerFailure {
            scanner_id,
            message: "scanner failed successfully!".to_string(),
        });

        let bytes = flexbuffers::to_vec(&v2).expect("to serialize");

        let v1: RemoteQueryScannerNextResult =
            flexbuffers::from_slice(&bytes).expect("to deserialize");

        assert!(
            matches!(v1, RemoteQueryScannerNextResult::Failure { scanner_id: id, message} if id == scanner_id && message == "scanner failed successfully!" )
        )
    }
}
