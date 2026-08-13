// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::any::Any;

use datafusion::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::error::DataFusionError;

use crate::notes::QueryNotes;

/// Restate-specific per-query options, registered as a DataFusion config
/// extension under the `restate.` namespace.
///
/// The long-lived shared [`SessionContext`](datafusion::prelude::SessionContext)
/// holds the node-wide defaults (settable through the
/// `admin.query-engine.datafusion-options` passthrough, e.g.
/// `restate.pushdown_enabled = "true"`). Each query plans on a cloned
/// `SessionState`, so per-query mutations (from query hints) never leak into
/// other queries.
#[derive(Debug, Clone, Default)]
pub struct RestateQueryOptions {
    /// Whether the scan-fragment-pushdown physical optimizer rule may rewrite
    /// this query's plan. Enabled per query with the `/*+ enable pushdown */`
    /// hint, or node-wide via `restate.pushdown_enabled` in
    /// `admin.query-engine.datafusion-options`.
    pub pushdown_enabled: bool,
    /// Note sink for the current query. Not a config value: it is invisible
    /// to `set`/`entries` and exists here only because `&ConfigOptions` is
    /// the sole channel from `QueryContext::execute` to physical optimizer
    /// rules. `cloned()` intentionally shares the sink (a bend of the
    /// deep-clone contract of [`ExtensionOptions`]); this is sound because a
    /// fresh sink is installed on the per-query state before planning, so
    /// sharing never crosses a query boundary.
    pub notes: QueryNotes,
}

impl ExtensionOptions for RestateQueryOptions {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> Result<(), DataFusionError> {
        match key {
            "pushdown_enabled" => {
                self.pushdown_enabled = value.trim().parse().map_err(|e| {
                    DataFusionError::Configuration(format!(
                        "invalid boolean for restate.pushdown_enabled: '{value}' ({e})"
                    ))
                })?;
                Ok(())
            }
            _ => Err(DataFusionError::Configuration(format!(
                "unknown restate query option: '{key}'"
            ))),
        }
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![ConfigEntry {
            key: format!("{}.pushdown_enabled", Self::PREFIX),
            value: Some(self.pushdown_enabled.to_string()),
            description: "Enable scan fragment pushdown to the nodes hosting partition data",
        }]
    }
}

impl ConfigExtension for RestateQueryOptions {
    const PREFIX: &'static str = "restate";
}
