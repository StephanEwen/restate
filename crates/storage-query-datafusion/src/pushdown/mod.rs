// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Scan fragment pushdown: executing filter/projection (and later partial
//! aggregation) plan fragments on the nodes hosting partition data. See
//! `docs/dev/datafusion_improvements/` for the design.

mod exec;
pub(crate) mod fragment;
mod rule;
#[cfg(test)]
mod tests;

pub(crate) use rule::PushScanFragment;
