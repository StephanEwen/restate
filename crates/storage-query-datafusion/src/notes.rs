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

use parking_lot::Mutex;

/// A human-readable note produced while planning or executing a query,
/// e.g. "using scan fragment pushdown for table sys_vqueue_meta" or
/// "cannot push down scan fragment: expression is not serializable".
///
/// Notes are informational only: they never affect query results and are
/// surfaced to clients (e.g. the UI) alongside the result stream.
#[derive(Debug, Clone)]
pub struct QueryNote {
    pub message: String,
}

/// Shared, thread-safe collector of [`QueryNote`]s for a single query.
///
/// One collector is created per query execution. Handles are cheap to clone
/// and can be embedded in planning structures (optimizer rules) as well as
/// execution plan nodes, so notes can be emitted during both planning and
/// execution. Consumers snapshot the collected notes at response-assembly
/// time; notes emitted during execution are only guaranteed to be visible
/// in snapshots taken after the result stream has completed.
#[derive(Debug, Clone, Default)]
pub struct QueryNotes {
    inner: Arc<Mutex<Vec<QueryNote>>>,
}

impl QueryNotes {
    pub fn add(&self, message: impl Into<String>) {
        self.inner.lock().push(QueryNote {
            message: message.into(),
        });
    }

    /// Returns a copy of the notes collected so far.
    pub fn snapshot(&self) -> Vec<QueryNote> {
        self.inner.lock().clone()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().is_empty()
    }
}
