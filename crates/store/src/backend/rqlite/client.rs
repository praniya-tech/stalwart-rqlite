/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! Minimal client for the rqlite HTTP API (`/db/query`, `/db/execute`, `/status`).

use super::into_error;
use reqwest::{Client, StatusCode, header::CONTENT_TYPE};
use serde_json::{Map, Value as Json};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

/// How long idempotent requests keep retrying while the cluster has no leader
/// (for example during an election) or no node can be reached.
const UNAVAILABLE_RETRY_TIME: Duration = Duration::from_secs(15);
const UNAVAILABLE_BACKOFF_MIN: Duration = Duration::from_millis(50);
const UNAVAILABLE_BACKOFF_MAX: Duration = Duration::from_millis(1000);

pub(crate) struct RqliteClient {
    pub(crate) http: Client,
    pub(crate) urls: Vec<String>,
    preferred: AtomicUsize,
    auth: Option<(String, Option<String>)>,
    level: String,
}

/// Result of a single `SELECT` statement.
#[derive(Debug, Default)]
pub(crate) struct Rows {
    pub(crate) columns: Vec<String>,
    pub(crate) types: Vec<String>,
    pub(crate) values: Vec<Vec<Json>>,
}

#[derive(Debug)]
pub(crate) enum ExecError {
    /// A statement returned an error. When executed inside a transaction the
    /// whole transaction was rolled back by rqlite.
    Statement(String),
    /// No rqlite node could be reached, or the cluster currently has no leader.
    /// The request was not applied.
    Unavailable(trc::Error),
    /// Any other failure (including timeouts, whose outcome is unknown).
    Other(trc::Error),
}

impl ExecError {
    pub(crate) fn into_trc(self) -> trc::Error {
        match self {
            ExecError::Statement(err) => into_error(err),
            ExecError::Unavailable(err) | ExecError::Other(err) => err,
        }
    }
}

impl RqliteClient {
    pub(crate) fn new(
        http: Client,
        urls: Vec<String>,
        auth: Option<(String, Option<String>)>,
        level: String,
    ) -> Self {
        Self {
            http,
            urls,
            preferred: AtomicUsize::new(0),
            auth,
            level,
        }
    }

    /// Runs read-only statements, retrying while the cluster is unavailable.
    pub(crate) async fn query(&self, stmts: &[Json]) -> trc::Result<Vec<Rows>> {
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            match self.query_once(stmts).await {
                Err(ExecError::Unavailable(err)) => {
                    if !wait_unavailable(started, &mut attempt).await {
                        return Err(err);
                    }
                }
                result => return result.map_err(ExecError::into_trc),
            }
        }
    }

    pub(crate) async fn query_once(&self, stmts: &[Json]) -> Result<Vec<Rows>, ExecError> {
        let params = format!("?level={}", self.level);
        let results = parse_results(self.post("/db/query", &params, stmts).await?)?;
        results
            .into_iter()
            .map(|result| Rows::parse(result).map_err(ExecError::Statement))
            .collect()
    }

    /// Executes statements once. With `transaction` set, all statements are
    /// applied atomically or not at all.
    pub(crate) async fn execute_once(
        &self,
        stmts: &[Json],
        transaction: bool,
    ) -> Result<Vec<u64>, ExecError> {
        let params = if transaction { "?transaction" } else { "" };
        let results = parse_results(self.post("/db/execute", params, stmts).await?)?;
        let mut affected = Vec::with_capacity(results.len());
        for result in results {
            if let Some(err) = result.get("error").and_then(Json::as_str) {
                return Err(ExecError::Statement(err.to_string()));
            }
            affected.push(
                result
                    .get("rows_affected")
                    .and_then(Json::as_u64)
                    .unwrap_or_default(),
            );
        }
        Ok(affected)
    }

    /// Executes statements, retrying while the cluster is unavailable. Only use
    /// this for statements that are safe to apply again.
    pub(crate) async fn execute(&self, stmts: &[Json], transaction: bool) -> trc::Result<Vec<u64>> {
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            match self.execute_once(stmts, transaction).await {
                Err(ExecError::Unavailable(err)) => {
                    if !wait_unavailable(started, &mut attempt).await {
                        return Err(err);
                    }
                }
                result => return result.map_err(ExecError::into_trc),
            }
        }
    }

    async fn post(&self, path: &str, params: &str, body: &[Json]) -> Result<Json, ExecError> {
        let body = serde_json::to_vec(body).map_err(|err| ExecError::Other(into_error(err)))?;
        let total = self.urls.len();
        let start = self.preferred.load(Ordering::Relaxed) % total;
        let mut last_err = None;

        for offset in 0..total {
            let idx = (start + offset) % total;
            let url = format!("{}{path}{params}", self.urls[idx]);
            let mut request = self
                .http
                .post(&url)
                .header(CONTENT_TYPE, "application/json")
                .body(body.clone());
            if let Some((username, password)) = &self.auth {
                request = request.basic_auth(username, password.as_ref());
            }

            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    let bytes = response
                        .bytes()
                        .await
                        .map_err(|err| ExecError::Other(into_error(err).ctx(trc::Key::Url, url.clone())))?;

                    if status == StatusCode::SERVICE_UNAVAILABLE {
                        last_err = Some(
                            into_error(String::from_utf8_lossy(&bytes))
                                .details("rqlite node unavailable or no leader")
                                .ctx(trc::Key::Url, url),
                        );
                        continue;
                    } else if !status.is_success() {
                        return Err(ExecError::Other(
                            into_error(String::from_utf8_lossy(&bytes))
                                .details(format!("rqlite returned HTTP status {status}"))
                                .ctx(trc::Key::Url, url),
                        ));
                    }

                    if offset != 0 {
                        self.preferred.store(idx, Ordering::Relaxed);
                    }

                    return serde_json::from_slice(&bytes).map_err(|err| {
                        ExecError::Other(
                            into_error(err)
                                .details("Failed to parse rqlite response")
                                .ctx(trc::Key::Url, url),
                        )
                    });
                }
                Err(err) if err.is_connect() => {
                    last_err = Some(into_error(err).ctx(trc::Key::Url, url));
                }
                Err(err) => {
                    // Timeouts and broken connections: the request may or may
                    // not have been applied, so it must not be retried blindly.
                    return Err(ExecError::Other(into_error(err).ctx(trc::Key::Url, url)));
                }
            }
        }

        Err(ExecError::Unavailable(last_err.unwrap_or_else(|| {
            into_error("No rqlite URLs configured")
        })))
    }

    /// Fetches `GET {base}/status` from a single node.
    pub(crate) async fn status(&self, base: &str, timeout: Duration) -> Result<Json, String> {
        let mut request = self.http.get(format!("{base}/status")).timeout(timeout);
        if let Some((username, password)) = &self.auth {
            request = request.basic_auth(username, password.as_ref());
        }
        let response = request.send().await.map_err(|err| err.to_string())?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("rqlite /status returned HTTP status {status}"));
        }
        let bytes = response.bytes().await.map_err(|err| err.to_string())?;
        serde_json::from_slice(&bytes).map_err(|err| err.to_string())
    }
}

async fn wait_unavailable(started: Instant, attempt: &mut u32) -> bool {
    if started.elapsed() >= UNAVAILABLE_RETRY_TIME {
        return false;
    }
    let delay = UNAVAILABLE_BACKOFF_MIN
        .saturating_mul(1 << (*attempt).min(8))
        .min(UNAVAILABLE_BACKOFF_MAX);
    *attempt += 1;
    tokio::time::sleep(delay).await;
    true
}

fn parse_results(response: Json) -> Result<Vec<Map<String, Json>>, ExecError> {
    let Json::Object(mut response) = response else {
        return Err(ExecError::Other(into_error(
            "Unexpected rqlite response: not a JSON object",
        )));
    };
    if let Some(err) = response.get("error").and_then(Json::as_str) {
        return Err(ExecError::Statement(err.to_string()));
    }
    match response.remove("results") {
        Some(Json::Array(results)) => results
            .into_iter()
            .map(|result| match result {
                Json::Object(result) => Ok(result),
                _ => Err(ExecError::Other(into_error(
                    "Unexpected rqlite response: result is not an object",
                ))),
            })
            .collect(),
        _ => Err(ExecError::Other(into_error(
            "Unexpected rqlite response: missing results",
        ))),
    }
}

impl Rows {
    fn parse(mut result: Map<String, Json>) -> Result<Self, String> {
        if let Some(err) = result.get("error").and_then(Json::as_str) {
            return Err(err.to_string());
        }

        fn strings(value: Option<Json>) -> Vec<String> {
            match value {
                Some(Json::Array(items)) => items
                    .into_iter()
                    .map(|item| match item {
                        Json::String(item) => item,
                        other => other.to_string(),
                    })
                    .collect(),
                _ => Vec::new(),
            }
        }

        let columns = strings(result.remove("columns"));
        let types = strings(result.remove("types"));
        let values = match result.remove("values") {
            Some(Json::Array(rows)) => rows
                .into_iter()
                .map(|row| match row {
                    Json::Array(row) => Ok(row),
                    _ => Err("Unexpected rqlite response: row is not an array".to_string()),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => Vec::new(),
        };

        Ok(Rows {
            columns,
            types,
            values,
        })
    }
}

/// Builds a parameterized statement: `["SQL", param1, param2, ...]`.
#[inline]
pub(crate) fn stmt<const N: usize>(sql: &str, params: [Json; N]) -> Json {
    let mut items = Vec::with_capacity(N + 1);
    items.push(Json::String(sql.to_string()));
    items.extend(params);
    Json::Array(items)
}

#[inline]
pub(crate) fn hex_param(bytes: &[u8]) -> Json {
    Json::String(super::hex_encode(bytes))
}

/// Reads a hex encoded column (produced by `hex(column)`).
pub(crate) fn hex_column(row: &[Json], idx: usize) -> trc::Result<Vec<u8>> {
    match row.get(idx) {
        Some(Json::String(text)) => super::hex_decode(text),
        Some(Json::Null) | None => Ok(Vec::new()),
        Some(other) => Err(into_error(format!(
            "Unexpected rqlite column value {other}, expected hex string"
        ))),
    }
}

/// Reads an integer column.
pub(crate) fn int_column(row: &[Json], idx: usize) -> trc::Result<i64> {
    match row.get(idx) {
        Some(Json::Number(number)) => number
            .as_i64()
            .or_else(|| number.as_f64().map(|value| value as i64))
            .ok_or_else(|| into_error(format!("Invalid rqlite integer {number}"))),
        Some(Json::String(text)) => text
            .parse()
            .map_err(|_| into_error(format!("Invalid rqlite integer {text:?}"))),
        Some(Json::Null) | None => Ok(0),
        Some(other) => Err(into_error(format!(
            "Unexpected rqlite column value {other}, expected integer"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_query_results() {
        let response = json!({
            "results": [
                {"columns": ["hex(k)", "v"], "types": ["text", "integer"], "values": [["0a0b", 5], ["ff", -1]]},
                {"columns": ["hex(v)"], "types": ["text"]},
                {"error": "no such table: zz"}
            ]
        });
        let results = parse_results(response).unwrap();
        assert_eq!(results.len(), 3);
        let mut results = results.into_iter();

        let rows = Rows::parse(results.next().unwrap()).unwrap();
        assert_eq!(rows.values.len(), 2);
        assert_eq!(hex_column(&rows.values[0], 0).unwrap(), vec![0x0a, 0x0b]);
        assert_eq!(int_column(&rows.values[0], 1).unwrap(), 5);
        assert_eq!(int_column(&rows.values[1], 1).unwrap(), -1);

        let rows = Rows::parse(results.next().unwrap()).unwrap();
        assert!(rows.values.is_empty());

        assert_eq!(
            Rows::parse(results.next().unwrap()).unwrap_err(),
            "no such table: zz"
        );
    }

    #[test]
    fn parse_top_level_error() {
        match parse_results(json!({"error": "boom"})) {
            Err(ExecError::Statement(err)) => assert_eq!(err, "boom"),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn build_statement() {
        assert_eq!(
            stmt("SELECT 1 FROM t WHERE k = unhex(?)", [hex_param(&[1, 2])]),
            json!(["SELECT 1 FROM t WHERE k = unhex(?)", "0102"])
        );
    }
}
