/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! rqlite leadership notifier.
//!
//! Polls `GET /status` on the local rqlite node and reports whether *this*
//! node is the Raft leader to an HTTP endpoint (typically a sidecar that moves
//! a floating IP). Role changes are debounced so short network blips and
//! elections that settle quickly are never reported. The current role is also
//! re-sent periodically so a restarted sidecar converges.
//!
//! rqlite's `RegisterLeaderChange` channel is internal to the Go process and is
//! not exposed over HTTP, so polling is used instead.

use super::RqliteStore;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde_json::{Value as Json, json};
use std::{
    sync::Weak,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::MissedTickBehavior;

const NOTIFY_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_STATUS_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_NOTIFY_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub(crate) struct LeaderNotifierConfig {
    /// Base URL of the local rqlite node (the first configured URL).
    pub(crate) status_url: String,
    /// Endpoint receiving the notifications.
    pub(crate) notify_url: String,
    /// Optional value for the `Authorization` header of notifications.
    pub(crate) notify_auth: Option<String>,
    pub(crate) poll_interval: Duration,
    pub(crate) debounce: Duration,
    pub(crate) resend_interval: Duration,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct NodeStatus {
    pub(crate) is_leader: bool,
    pub(crate) node_id: Option<String>,
    pub(crate) leader_id: Option<String>,
    pub(crate) leader_addr: Option<String>,
    pub(crate) term: Option<u64>,
    pub(crate) error: Option<String>,
}

/// Turns raw role observations into debounced role changes.
#[derive(Debug)]
pub(crate) struct Debouncer {
    debounce: Duration,
    reported: Option<bool>,
    candidate: Option<(bool, Instant)>,
}

impl Debouncer {
    pub(crate) fn new(debounce: Duration) -> Self {
        Self {
            debounce,
            reported: None,
            candidate: None,
        }
    }

    /// The role that was last reported, if any.
    pub(crate) fn reported(&self) -> Option<bool> {
        self.reported
    }

    /// Records an observation. Returns the new role once a role different from
    /// the reported one has been observed continuously for the debounce period.
    pub(crate) fn observe(&mut self, is_leader: bool, now: Instant) -> Option<bool> {
        if self.reported == Some(is_leader) {
            self.candidate = None;
            return None;
        }

        let since = match self.candidate {
            Some((candidate, since)) if candidate == is_leader => since,
            _ => {
                self.candidate = Some((is_leader, now));
                now
            }
        };

        if now.saturating_duration_since(since) >= self.debounce {
            self.reported = Some(is_leader);
            self.candidate = None;
            Some(is_leader)
        } else {
            None
        }
    }
}

pub(crate) fn parse_status(status: &Json) -> NodeStatus {
    fn string(value: Option<&Json>) -> Option<String> {
        match value? {
            Json::String(text) if !text.is_empty() => Some(text.clone()),
            Json::Number(number) => Some(number.to_string()),
            _ => None,
        }
    }

    let node_id = string(status.pointer("/store/node_id"));
    let leader_id = string(status.pointer("/store/leader/node_id"));
    let leader_addr = string(status.pointer("/store/leader/addr"));
    let term = string(status.pointer("/store/raft/term")).and_then(|term| term.parse().ok());
    let is_leader = match status.pointer("/store/raft/state").and_then(Json::as_str) {
        Some(state) => state.eq_ignore_ascii_case("leader"),
        None => node_id.is_some() && node_id == leader_id,
    };

    NodeStatus {
        is_leader,
        node_id,
        leader_id,
        leader_addr,
        term,
        error: None,
    }
}

pub(crate) fn spawn(store: Weak<RqliteStore>, config: LeaderNotifierConfig) {
    tokio::spawn(run(store, config));
}

async fn run(store: Weak<RqliteStore>, config: LeaderNotifierConfig) {
    let status_timeout = config.poll_interval.saturating_mul(2).max(MIN_STATUS_TIMEOUT);
    let mut interval = tokio::time::interval(config.poll_interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut debouncer = Debouncer::new(config.debounce);
    let mut details = NodeStatus::default();
    let mut sequence = 0u64;
    let mut pending: Option<&'static str> = None;
    let mut last_sent: Option<Instant> = None;
    let mut next_attempt = Instant::now();
    let mut failures = 0u32;

    loop {
        interval.tick().await;

        let Some(store) = store.upgrade() else {
            return;
        };
        let http = store.client.http.clone();
        let status = match store
            .client
            .status(&config.status_url, status_timeout)
            .await
        {
            Ok(status) => parse_status(&status),
            Err(err) => NodeStatus {
                error: Some(err),
                ..Default::default()
            },
        };
        drop(store);

        let now = Instant::now();
        if let Some(is_leader) = debouncer.observe(status.is_leader, now) {
            trc::event!(
                Cluster(trc::ClusterEvent::LeaderChanged),
                Result = is_leader,
                Id = status.node_id.clone().unwrap_or_default(),
                Url = config.status_url.clone(),
                Reason = status.error.clone().unwrap_or_default(),
            );
            pending = Some("changed");
            failures = 0;
            next_attempt = now;
        }

        // Keep the most recent details that agree with the reported role.
        if debouncer.reported() == Some(status.is_leader) {
            details = status;
        }

        let Some(is_leader) = debouncer.reported() else {
            continue;
        };
        if pending.is_none()
            && last_sent.is_some_and(|sent| now.duration_since(sent) >= config.resend_interval)
        {
            pending = Some("resend");
        }
        let Some(reason) = pending else {
            continue;
        };
        if now < next_attempt {
            continue;
        }

        sequence += 1;
        let payload = payload(is_leader, &details, sequence, reason);
        match notify(&http, &config, &payload).await {
            Ok(()) => {
                pending = None;
                last_sent = Some(now);
                failures = 0;
            }
            Err(err) => {
                if failures % 10 == 0 {
                    trc::event!(
                        Cluster(trc::ClusterEvent::LeaderNotifyFailed),
                        Url = config.notify_url.clone(),
                        Result = is_leader,
                        Reason = err,
                        Attempt = failures + 1,
                    );
                }
                failures += 1;
                next_attempt = now
                    + Duration::from_millis(250)
                        .saturating_mul(1 << failures.min(8))
                        .min(MAX_NOTIFY_BACKOFF);
            }
        }
    }
}

pub(crate) fn payload(is_leader: bool, status: &NodeStatus, sequence: u64, reason: &str) -> Json {
    json!({
        "event": "rqlite.leader",
        "reason": reason,
        "isLeader": is_leader,
        "nodeId": status.node_id,
        "leaderId": status.leader_id,
        "leaderAddr": status.leader_addr,
        "term": status.term,
        "sequence": sequence,
        "timestamp": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default(),
        "error": status.error,
    })
}

async fn notify(
    http: &reqwest::Client,
    config: &LeaderNotifierConfig,
    payload: &Json,
) -> Result<(), String> {
    let body = serde_json::to_vec(payload).map_err(|err| err.to_string())?;
    let mut request = http
        .post(&config.notify_url)
        .timeout(NOTIFY_TIMEOUT)
        .header(CONTENT_TYPE, "application/json")
        .body(body);
    if let Some(auth) = &config.notify_auth {
        request = request.header(AUTHORIZATION, auth);
    }
    let response = request.send().await.map_err(|err| err.to_string())?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(format!(
            "Notification endpoint returned HTTP status {}",
            response.status()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debounce_ignores_short_blips() {
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);
        let mut debouncer = Debouncer::new(Duration::from_millis(3000));

        // Initial role is only reported once it has been stable long enough.
        assert_eq!(debouncer.observe(false, at(0)), None);
        assert_eq!(debouncer.observe(false, at(2999)), None);
        assert_eq!(debouncer.observe(false, at(3000)), Some(false));
        assert_eq!(debouncer.observe(false, at(3500)), None);

        // A 1s blip to leader is never reported.
        assert_eq!(debouncer.observe(true, at(4000)), None);
        assert_eq!(debouncer.observe(true, at(5000)), None);
        assert_eq!(debouncer.observe(false, at(5500)), None);
        assert_eq!(debouncer.observe(true, at(6000)), None);
        // ... and the debounce timer restarts after the blip ended.
        assert_eq!(debouncer.observe(true, at(8999)), None);
        assert_eq!(debouncer.observe(true, at(9000)), Some(true));
        assert_eq!(debouncer.reported(), Some(true));

        // Losing leadership is debounced the same way.
        assert_eq!(debouncer.observe(false, at(10000)), None);
        assert_eq!(debouncer.observe(false, at(13000)), Some(false));
    }

    #[test]
    fn zero_debounce_reports_immediately() {
        let now = Instant::now();
        let mut debouncer = Debouncer::new(Duration::ZERO);
        assert_eq!(debouncer.observe(true, now), Some(true));
        assert_eq!(debouncer.observe(true, now), None);
        assert_eq!(debouncer.observe(false, now), Some(false));
    }

    #[test]
    fn parse_rqlite_status() {
        let status = json!({
            "store": {
                "node_id": "node1",
                "leader": {"node_id": "node1", "addr": "10.0.0.1:4002"},
                "raft": {"state": "Leader", "term": "7"}
            }
        });
        let status = parse_status(&status);
        assert!(status.is_leader);
        assert_eq!(status.node_id.as_deref(), Some("node1"));
        assert_eq!(status.leader_addr.as_deref(), Some("10.0.0.1:4002"));
        assert_eq!(status.term, Some(7));

        let follower = parse_status(&json!({
            "store": {
                "node_id": "node2",
                "leader": {"node_id": "node1", "addr": "10.0.0.1:4002"},
                "raft": {"state": "Follower", "term": 7}
            }
        }));
        assert!(!follower.is_leader);
        assert_eq!(follower.term, Some(7));

        let unknown = parse_status(&json!({}));
        assert!(!unknown.is_leader);
    }

    #[test]
    fn notification_payload() {
        let status = NodeStatus {
            is_leader: true,
            node_id: Some("node1".into()),
            leader_id: Some("node1".into()),
            leader_addr: Some("10.0.0.1:4002".into()),
            term: Some(3),
            error: None,
        };
        let payload = payload(true, &status, 42, "changed");
        assert_eq!(payload["event"], "rqlite.leader");
        assert_eq!(payload["isLeader"], true);
        assert_eq!(payload["nodeId"], "node1");
        assert_eq!(payload["sequence"], 42);
        assert_eq!(payload["reason"], "changed");
        assert_eq!(payload["term"], 3);
    }
}
