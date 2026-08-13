// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Json, http};
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::json::writer::JsonArray;
use datafusion::common::DataFusionError;
use futures::{StreamExt, TryStreamExt};
use http::{HeaderMap, HeaderValue};
use http_body::Frame;
use http_body_util::StreamBody;
use parking_lot::Mutex;
use serde::Serialize;

use restate_admin_rest_model::query::QueryRequest;
use restate_core::network::TransportConnect;
use restate_storage_query_datafusion::notes::{QueryNote, QueryNotes};
use restate_types::invocation::client::InvocationClient;
use restate_types::schema::registry::{DiscoveryClient, MetadataService, TelemetryClient};

use crate::query_utils::{RecordBatchWriter, WriteRecordBatchStream};
use crate::state::AdminServiceState;

const RETRY_AFTER_HEADER: &str = "Retry-After";

/// Response header carrying the informational query notes that are known when
/// the response starts streaming (i.e. planning-time notes). Notes emitted
/// while the result streams (e.g. per-partition fallback events) are only
/// present in the JSON body's `notes` key, which is written when the stream
/// finishes.
const QUERY_NOTES_HEADER: &str = "x-restate-query-notes";

/// Serialized form of a query note, both in the notes header and in the JSON
/// response body's `notes` key.
#[derive(Debug, Serialize, utoipa::ToSchema)]
struct QueryNoteBody {
    message: String,
}

impl From<QueryNote> for QueryNoteBody {
    fn from(note: QueryNote) -> Self {
        Self {
            message: note.message,
        }
    }
}

fn serialize_notes(notes: &QueryNotes) -> Option<String> {
    if notes.is_empty() {
        return None;
    }
    let notes: Vec<QueryNoteBody> = notes.snapshot().into_iter().map(Into::into).collect();
    serde_json::to_string(&notes).ok()
}

/// Error response for query endpoint.
#[derive(Debug, Serialize, utoipa::ToSchema)]
struct QueryErrorBody {
    message: String,
}

/// Errors that can occur when executing a query.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QueryError {
    #[error("Datafusion error: {0}")]
    Datafusion(#[from] datafusion::error::DataFusionError),
    #[error("Query service not available")]
    Unavailable,
    #[error("Rate limited")]
    RateLimited(#[from] gardal::RateLimited),
}

impl From<restate_storage_query_datafusion::context::QueryError> for QueryError {
    fn from(err: restate_storage_query_datafusion::context::QueryError) -> Self {
        match err {
            restate_storage_query_datafusion::context::QueryError::DataFusion(e) => {
                Self::Datafusion(e)
            }
            restate_storage_query_datafusion::context::QueryError::RateLimited(e) => {
                Self::RateLimited(e)
            }
        }
    }
}

impl IntoResponse for QueryError {
    fn into_response(self) -> Response {
        let mut headers = http::HeaderMap::new();
        let status_code = match &self {
            QueryError::Datafusion(datafusion::error::DataFusionError::Plan(_))
            | QueryError::Datafusion(datafusion::error::DataFusionError::SchemaError(_, _))
            | QueryError::Datafusion(datafusion::error::DataFusionError::SQL(_, _)) => {
                StatusCode::BAD_REQUEST
            }
            QueryError::Datafusion(_) => StatusCode::INTERNAL_SERVER_ERROR,
            QueryError::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            QueryError::RateLimited(e) => {
                headers.insert(
                    RETRY_AFTER_HEADER,
                    HeaderValue::from(std::cmp::max(e.earliest_retry_after().as_secs(), 1)),
                );
                StatusCode::TOO_MANY_REQUESTS
            }
        };

        (
            status_code,
            headers,
            Json(QueryErrorBody {
                message: self.to_string(),
            }),
        )
            .into_response()
    }
}

/// Query the system and service state by using SQL.
#[utoipa::path(
    post,
    path = "/query",
    operation_id = "query",
    tag = "introspection",
    responses(
        (status = 200, description = "Query results",
            content (
                ("application/vnd.apache.arrow.stream"),
                ("application/json", example = json!({"rows": []}))
            )),
        (status = 500, description = "Datafusion error", body = QueryErrorBody),
        (status = 503, description = "Query service not available", body = QueryErrorBody),
    )
)]
pub(crate) async fn query<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    headers: HeaderMap,
    Json(payload): Json<QueryRequest>,
) -> Result<Response, QueryError>
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    let Some(query_context) = state.query_context.as_ref() else {
        return Err(QueryError::Unavailable);
    };

    let query_result = query_context.execute(&payload.query).await?;
    let notes = query_result.notes.clone();

    let (result_stream, content_type) = match headers.get(http::header::ACCEPT) {
        Some(v) if v == HeaderValue::from_static("application/json") => (
            WriteRecordBatchStream::<JsonWriter>::new(
                query_result.stream,
                payload.query,
                notes.clone(),
            )?
            .map_ok(Frame::data)
            .left_stream(),
            "application/json",
        ),
        _ => (
            WriteRecordBatchStream::<StreamWriter<Vec<u8>>>::new(
                query_result.stream,
                payload.query,
                notes.clone(),
            )?
            .map_ok(Frame::data)
            .right_stream(),
            "application/vnd.apache.arrow.stream",
        ),
    };

    let mut result_stream = result_stream.peekable();

    // return an error (instead of just closing the stream) if there is a error getting the first record batch (eg, out of memory)
    if let Some(Err(_)) = futures::stream::Peekable::peek(Pin::new(&mut result_stream)).await {
        let err = result_stream.next().await.unwrap().unwrap_err();
        return Err(err.into());
    }

    let mut response = Response::builder().header(http::header::CONTENT_TYPE, content_type);

    // Notes known at this point (planning-time notes) travel as a header; the
    // JSON body additionally carries the complete set once the stream ends.
    if let Some(header_value) =
        serialize_notes(&notes).and_then(|serialized| HeaderValue::from_str(&serialized).ok())
    {
        response = response.header(QUERY_NOTES_HEADER, header_value);
    }

    Ok(response
        .body(StreamBody::new(result_stream))
        .expect("content-type header is correct")
        .into_response())
}

#[derive(Clone)]
// unfortunately the json writer doesnt give a way to get a mutable reference to the underlying writer, so we need another pointer in to its buffer
// we use a lock here to help make the writer send/sync, despite it being totally uncontended :(
struct LockWriter(Arc<Mutex<Vec<u8>>>);

impl LockWriter {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }

    fn take(&self) -> Vec<u8> {
        let mut vec = self.0.lock();
        let new_vec = Vec::with_capacity(vec.capacity());
        std::mem::replace(&mut vec, new_vec)
    }
}

impl Write for LockWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.lock().flush()
    }
}

pub(crate) struct JsonWriter {
    json_writer: datafusion::arrow::json::Writer<LockWriter, JsonArray>,
    lock_writer: LockWriter,
    notes: QueryNotes,
    finished: bool,
}

impl RecordBatchWriter for JsonWriter {
    fn new(_schema: &Schema, notes: QueryNotes) -> Result<Self, DataFusionError> {
        let mut lock_writer = LockWriter::new();
        // we write out under 'rows' key so that we may add extra keys later (eg 'schema')
        lock_writer.write_all(br#"{"rows":"#)?;
        Ok(Self {
            json_writer: datafusion::arrow::json::Writer::new(lock_writer.clone()),
            lock_writer,
            notes,
            finished: false,
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<Bytes, DataFusionError> {
        self.json_writer.write(batch)?;
        Ok(Bytes::from(self.lock_writer.take()))
    }

    fn finish(&mut self) -> Result<Bytes, DataFusionError> {
        if !self.finished {
            self.finished = true;

            self.json_writer.finish()?;
            // the stream has ended, so the note collector now holds the
            // complete set of planning- and execution-time notes.
            if let Some(notes) = serialize_notes(&self.notes) {
                self.lock_writer.write_all(br#","notes":"#)?;
                self.lock_writer.write_all(notes.as_bytes())?;
            }
            self.lock_writer.write_all(b"}")?;
        }
        Ok(Bytes::from(self.lock_writer.take()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::UInt64Array;
    use datafusion::arrow::datatypes::{DataType, Field};

    use super::*;

    fn write_all(writer: &mut JsonWriter, batches: &[RecordBatch]) -> String {
        let mut out = Vec::new();
        for batch in batches {
            out.extend_from_slice(&writer.write(batch).unwrap());
        }
        out.extend_from_slice(&writer.finish().unwrap());
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn json_writer_appends_notes_and_stays_valid_json() {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::UInt64, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![7]))])
                .unwrap();

        // with notes, including one added between write and finish (execution-time note)
        let notes = QueryNotes::default();
        notes.add("planning note");
        let mut writer = JsonWriter::new(&schema, notes.clone()).unwrap();
        let mut out = Vec::new();
        out.extend_from_slice(&writer.write(&batch).unwrap());
        notes.add("execution note");
        out.extend_from_slice(&writer.finish().unwrap());
        let parsed: serde_json::Value =
            serde_json::from_slice(&out).expect("body must be valid JSON");
        assert_eq!(parsed["rows"][0]["c"], 7);
        assert_eq!(parsed["notes"][0]["message"], "planning note");
        assert_eq!(parsed["notes"][1]["message"], "execution note");

        // without notes the body has no "notes" key and stays backwards compatible
        let mut writer = JsonWriter::new(&schema, QueryNotes::default()).unwrap();
        let out = write_all(&mut writer, &[batch]);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["rows"][0]["c"], 7);
        assert!(parsed.get("notes").is_none());

        // empty result set with notes
        let notes = QueryNotes::default();
        notes.add("only note");
        let mut writer = JsonWriter::new(&schema, notes).unwrap();
        let out = write_all(&mut writer, &[]);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["notes"][0]["message"], "only note");
    }
}
