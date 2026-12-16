/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

use super::{
    RqliteStore,
    client::{RqliteClient, stmt},
    leader::{self, LeaderNotifierConfig},
    sql::{GUARD_TABLE, SqlStatements},
};
use crate::{Shape, Store, Subspace};
use ::registry::schema::structs;
use std::{sync::Arc, time::Duration};
use utils::http::http1_client_builder;

const DEFAULT_URL: &str = "http://127.0.0.1:4001";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(500);
const DEFAULT_DEBOUNCE: Duration = Duration::from_secs(3);
const DEFAULT_RESEND_INTERVAL: Duration = Duration::from_secs(30);
const READ_LEVELS: &[&str] = &["none", "weak", "linearizable", "strong", "auto"];

impl RqliteStore {
    pub async fn open(config: structs::RqliteStore) -> Result<Store, String> {
        let mut urls = config
            .urls
            .iter()
            .map(|url| url.trim().trim_end_matches('/').to_string())
            .filter(|url| !url.is_empty())
            .collect::<Vec<_>>();
        if urls.is_empty() {
            urls.push(DEFAULT_URL.to_string());
        }
        for url in &urls {
            if !url.starts_with("http://") && !url.starts_with("https://") {
                return Err(format!(
                    "Invalid rqlite URL {url:?}: expected http:// or https://"
                ));
            }
        }

        let level = config
            .read_consistency
            .as_deref()
            .map(str::trim)
            .filter(|level| !level.is_empty())
            .unwrap_or("weak")
            .to_ascii_lowercase();
        if !READ_LEVELS.contains(&level.as_str()) {
            return Err(format!(
                "Invalid rqlite read consistency {level:?}, expected one of {}",
                READ_LEVELS.join(", ")
            ));
        }

        let password = config
            .auth_secret
            .secret()
            .await?
            .map(|secret| secret.into_owned());
        let auth = match (config.auth_username, password) {
            (Some(username), password) => Some((username, password)),
            (None, Some(_)) => {
                return Err("rqlite authSecret is set but authUsername is missing".to_string());
            }
            (None, None) => None,
        };

        let timeout = config
            .response_timeout
            .map(|timeout| timeout.into_inner())
            .unwrap_or(DEFAULT_TIMEOUT);
        let http = http1_client_builder(config.allow_invalid_certs)
            .timeout(timeout)
            .connect_timeout(timeout.min(Duration::from_secs(5)))
            .build()
            .map_err(|err| format!("Failed to build rqlite HTTP client: {err}"))?;

        let notifier = config
            .leader_notify_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(|notify_url| LeaderNotifierConfig {
                status_url: urls[0].clone(),
                notify_url: notify_url.to_string(),
                notify_auth: config.leader_notify_auth.clone().filter(|v| !v.is_empty()),
                poll_interval: config
                    .poll_interval
                    .map(|v| v.into_inner())
                    .unwrap_or(DEFAULT_POLL_INTERVAL)
                    .max(Duration::from_millis(50)),
                debounce: config
                    .leader_debounce
                    .map(|v| v.into_inner())
                    .unwrap_or(DEFAULT_DEBOUNCE),
                resend_interval: config
                    .leader_resend_interval
                    .map(|v| v.into_inner())
                    .unwrap_or(DEFAULT_RESEND_INTERVAL)
                    .max(Duration::from_secs(1)),
            });

        let store = Arc::new(RqliteStore {
            client: RqliteClient::new(http, urls, auth, level),
            sql: Arc::new(SqlStatements::new()),
        });

        if let Some(notifier) = notifier {
            leader::spawn(Arc::downgrade(&store), notifier);
        }

        Ok(Store::Rqlite(store))
    }

    pub(crate) async fn create_tables(&self) -> trc::Result<()> {
        let mut stmts = Subspace::ALL
            .iter()
            .copied()
            .map(|subspace| {
                let table = subspace.name();
                let columns = match subspace.shape() {
                    Shape::Value => "k BLOB PRIMARY KEY, v BLOB NOT NULL",
                    Shape::Presence => "k BLOB PRIMARY KEY",
                    Shape::Counter => "k BLOB PRIMARY KEY, v INTEGER NOT NULL DEFAULT 0",
                };
                stmt(
                    &format!("CREATE TABLE IF NOT EXISTS {table} ({columns})"),
                    [],
                )
            })
            .collect::<Vec<_>>();
        stmts.push(stmt(
            &format!("CREATE TABLE IF NOT EXISTS {GUARD_TABLE} (x INTEGER NOT NULL)"),
            [],
        ));

        self.client.execute(&stmts, true).await.map(|_| ())
    }
}
