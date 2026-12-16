/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! Batch writes using optimistic concurrency control.
//!
//! 1. The batch is "planned" against a local snapshot of the values it needs to
//!    read (ID allocation counters, `MergeFnc` targets, asserted values,
//!    `AddAndGet` counters). Values missing from the snapshot are fetched in one
//!    request and planning is repeated until every read is satisfied.
//! 2. The plan is a list of SQL statements, preceded by one guard statement per
//!    value read from the snapshot. Guards fail the transaction if a value no
//!    longer matches what was read.
//! 3. The statements are sent as a single atomic `/db/execute?transaction`
//!    request. On a guard failure the snapshot is discarded and the batch is
//!    retried with backoff.

use super::{
    RqliteStore,
    client::{ExecError, hex_column, hex_param, int_column, stmt},
    into_error,
    sql::{GUARD_TABLE, SqlStatements},
};
use crate::{
    Key, Shape, Subspace,
    write::{
        Advance, AssignedIds, AssignedIdsMark, Batch, BatchCursor, LogSet, MAX_COMMIT_ATTEMPTS,
        MAX_COMMIT_TIME, MergeResult, ValueOp, commit_backoff, exhausted,
    },
};
use ahash::{AHashMap, AHashSet};
use serde_json::Value as Json;
use std::time::Instant;
use trc::AddContext;

/// Upper bound on read/plan rounds for a single attempt. Each round only adds
/// keys whose location depends on values read in previous rounds.
const MAX_READ_ROUNDS: usize = 32;
/// Maximum statements per snapshot read request.
const READS_PER_REQUEST: usize = 500;

type SnapshotKey = (Subspace, Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Stored {
    Bytes(Vec<u8>),
    Int(i64),
    Present,
}

/// Values read from rqlite during the current attempt. `None` means the key
/// does not exist.
#[derive(Default)]
struct Snapshot {
    values: AHashMap<SnapshotKey, Option<Stored>>,
}

/// Writes made earlier in the same batch, so later operations observe them as
/// they would inside a real transaction.
enum Overlay {
    Value(Option<Vec<u8>>),
    CounterAbs(i64),
    CounterDelta(i64),
}

enum Plan {
    NeedReads(Vec<SnapshotKey>),
    Ready(Vec<Json>),
}

struct Planner<'s> {
    sql: &'s SqlStatements,
    snapshot: &'s Snapshot,
    overlay: AHashMap<SnapshotKey, Overlay>,
    cleared: Vec<(Subspace, Vec<u8>, Vec<u8>)>,
    guards: Vec<(SnapshotKey, Option<Stored>)>,
    guarded: AHashSet<SnapshotKey>,
    missing: Vec<SnapshotKey>,
    missing_set: AHashSet<SnapshotKey>,
    stmts: Vec<Json>,
}

impl RqliteStore {
    pub(crate) async fn write(
        &self,
        mut batch: Batch<'_>,
        assigned_ids: &mut AssignedIds,
    ) -> trc::Result<()> {
        let start = Instant::now();
        let mark = assigned_ids.mark();
        let mut retry_count = 0;

        loop {
            let mut snapshot = Snapshot::default();
            let mut rounds = 0;
            let stmts = loop {
                match plan(&self.sql, &mut batch, assigned_ids, mark, &snapshot)? {
                    Plan::Ready(stmts) => break stmts,
                    Plan::NeedReads(keys) => {
                        rounds += 1;
                        if rounds > MAX_READ_ROUNDS {
                            return Err(into_error(
                                "Too many read rounds while planning rqlite write",
                            )
                            .caused_by(trc::location!()));
                        }
                        self.read_snapshot(&mut snapshot, keys).await?;
                    }
                }
            };

            if stmts.is_empty() {
                return Ok(());
            }

            let err = match self.client.execute_once(&stmts, true).await {
                Ok(_) => return Ok(()),
                Err(ExecError::Statement(err)) if err.contains(GUARD_TABLE) => {
                    // A value read for this batch was modified concurrently.
                    into_error(err).details("Write conflict")
                }
                Err(ExecError::Statement(err)) if is_busy(&err) => into_error(err),
                Err(ExecError::Unavailable(err)) => err,
                Err(ExecError::Statement(err)) => {
                    return Err(into_error(err).caused_by(trc::location!()));
                }
                Err(ExecError::Other(err)) => return Err(err.caused_by(trc::location!())),
            };

            if retry_count >= MAX_COMMIT_ATTEMPTS || start.elapsed() >= MAX_COMMIT_TIME {
                return Err(exhausted(err, retry_count).caused_by(trc::location!()));
            }

            tokio::time::sleep(commit_backoff(retry_count)).await;
            retry_count += 1;
        }
    }

    async fn read_snapshot(
        &self,
        snapshot: &mut Snapshot,
        keys: Vec<SnapshotKey>,
    ) -> trc::Result<()> {
        for chunk in keys.chunks(READS_PER_REQUEST) {
            let stmts = chunk
                .iter()
                .map(|(subspace, key)| {
                    let sql = self.sql.get(*subspace);
                    let query = match subspace.shape() {
                        Shape::Value => &sql.get_value,
                        Shape::Counter => &sql.get_counter,
                        Shape::Presence => &sql.key_exists,
                    };
                    stmt(query, [hex_param(key)])
                })
                .collect::<Vec<_>>();
            let results = self.client.query(&stmts).await?;
            if results.len() != chunk.len() {
                return Err(into_error("rqlite returned an unexpected number of results"));
            }

            for ((subspace, key), rows) in chunk.iter().zip(results) {
                let value = match rows.values.first() {
                    None => None,
                    Some(row) => Some(match subspace.shape() {
                        Shape::Value => Stored::Bytes(hex_column(row, 0)?),
                        Shape::Counter => Stored::Int(int_column(row, 0)?),
                        Shape::Presence => Stored::Present,
                    }),
                };
                snapshot.values.insert((*subspace, key.clone()), value);
            }
        }

        Ok(())
    }

    pub(crate) async fn purge_store(&self) -> trc::Result<()> {
        let stmts = Subspace::ALL
            .iter()
            .copied()
            .filter(|subspace| matches!(subspace.shape(), Shape::Counter))
            .map(|subspace| stmt(&self.sql.get(subspace).purge_zero, []))
            .collect::<Vec<_>>();
        self.client
            .execute(&stmts, false)
            .await
            .map(|_| ())
            .caused_by(trc::location!())
    }

    pub(crate) async fn delete_range(&self, from: impl Key, to: impl Key) -> trc::Result<()> {
        let subspace = from.subspace();
        let from = from.serialize(0);
        let to = to.serialize(0);
        self.client
            .execute(
                &[stmt(
                    &self.sql.get(subspace).delete_range,
                    [hex_param(&from), hex_param(&to)],
                )],
                false,
            )
            .await
            .map(|_| ())
            .caused_by(trc::location!())
    }
}

fn is_busy(err: &str) -> bool {
    err.contains("database is locked") || err.contains("SQLITE_BUSY")
}

fn plan(
    sql: &SqlStatements,
    batch: &mut Batch<'_>,
    result: &mut AssignedIds,
    mark: AssignedIdsMark,
    snapshot: &Snapshot,
) -> trc::Result<Plan> {
    result.rollback(mark);
    let mut planner = Planner {
        sql,
        snapshot,
        overlay: AHashMap::new(),
        cleared: Vec::new(),
        guards: Vec::new(),
        guarded: AHashSet::new(),
        missing: Vec::new(),
        missing_set: AHashSet::new(),
        stmts: Vec::with_capacity(batch.ops.len()),
    };

    // ID allocations come first, everything else may depend on them.
    if batch.has_allocations() {
        let mut key = Vec::with_capacity(16);
        let mut complete = true;
        let allocations = batch.allocations().collect::<Vec<_>>();
        for allocation in allocations {
            key.clear();
            allocation.serialize_key_into(&mut key, 0);
            let by = allocation.increment_by();
            match planner.read_counter(Subspace::Counter, &key) {
                Some(current) if complete => {
                    let last_id = current + by;
                    planner.increment(Subspace::Counter, &key, by);
                    planner.overlay.insert(
                        (Subspace::Counter, key.clone()),
                        Overlay::CounterAbs(last_id),
                    );
                    result.apply(allocation, last_id)?;
                }
                Some(_) => {}
                None => complete = false,
            }
        }
        if !complete {
            return Ok(Plan::NeedReads(planner.missing));
        }
    }

    let mut cursor = BatchCursor::new(batch);
    let mut key = Vec::with_capacity(64);
    let mut log_buf = Vec::new();
    let mut log_scratch = Vec::new();
    let mut assert_failed = false;

    for op in batch.ops.iter_mut() {
        match cursor.advance(op, result) {
            Advance::Cursor => {}
            Advance::Value { class, op } => {
                cursor.value_key(class, &mut key, 0);
                let subspace = cursor.subspace(class);

                match op {
                    ValueOp::Set(set_value) => {
                        let value = set_value.resolve(result)?;
                        planner.set(subspace, &key, Some(value.as_ref()));
                    }
                    ValueOp::Clear => planner.set(subspace, &key, None),
                    ValueOp::MergeFnc(merge_op) => {
                        if let Some(current) = planner.read_bytes(subspace, &key) {
                            match (merge_op.0)(&*result, current.as_deref())? {
                                MergeResult::Update(value) => {
                                    planner.set(subspace, &key, Some(value.as_slice()))
                                }
                                MergeResult::Delete => planner.set(subspace, &key, None),
                                MergeResult::Skip => {}
                            }
                        }
                    }
                    ValueOp::AtomicAdd(by) => planner.atomic_add(subspace, &key, *by),
                    ValueOp::AddAndGet(by) => {
                        if let Some(current) = planner.read_counter(subspace, &key) {
                            let value = current + *by;
                            planner.increment(subspace, &key, *by);
                            planner
                                .overlay
                                .insert((subspace, key.clone()), Overlay::CounterAbs(value));
                            result.push_counter_id(value);
                        }
                    }
                }
            }
            Advance::Index {
                field,
                key: index_key,
                set,
            } => {
                cursor.index_key(field, index_key, &mut key, 0);
                let stmts = sql.get(Subspace::Indexes);
                let sql = if set {
                    &stmts.insert_presence
                } else {
                    &stmts.delete_key
                };
                planner.stmts.push(stmt(sql, [hex_param(&key)]));
            }
            Advance::Log { collection, set } => {
                cursor.log_key(collection, result, &mut key, 0);
                let value = match set {
                    LogSet::Bytes(bytes) => bytes.as_slice(),
                    LogSet::Pending(changes) => {
                        changes.serialize_into(
                            collection.is_prefixed(),
                            result,
                            &mut log_scratch,
                            &mut log_buf,
                        );
                        log_buf.as_slice()
                    }
                };
                planner.stmts.push(stmt(
                    &sql.get(Subspace::Logs).upsert_value,
                    [hex_param(&key), hex_param(value)],
                ));
            }
            Advance::ClearRange { subspace, from, to } => {
                planner.stmts.push(stmt(
                    &sql.get(subspace).delete_range,
                    [hex_param(from), hex_param(to)],
                ));
                planner.overlay.retain(|(overlay_subspace, overlay_key), _| {
                    *overlay_subspace != subspace
                        || overlay_key.as_slice() < from
                        || overlay_key.as_slice() >= to
                });
                planner.cleared.push((subspace, from.to_vec(), to.to_vec()));
            }
            Advance::Assert {
                class,
                assert_value,
            } => {
                cursor.value_key(class, &mut key, 0);
                if let Some(current) = planner.read_bytes(cursor.subspace(class), &key) {
                    let matches = match current {
                        Some(bytes) => assert_value.matches(&bytes),
                        None => assert_value.is_none(),
                    };
                    if !matches {
                        assert_failed = true;
                    }
                }
            }
        }
    }

    if !planner.missing.is_empty() {
        return Ok(Plan::NeedReads(planner.missing));
    } else if assert_failed {
        return Err(trc::StoreEvent::AssertValueFailed
            .into_err()
            .caused_by(trc::location!()));
    } else if planner.stmts.is_empty() {
        return Ok(Plan::Ready(Vec::new()));
    }

    // Guards run first, against the state before any of this batch's writes.
    let mut stmts = Vec::with_capacity(planner.guards.len() + planner.stmts.len());
    for ((subspace, key), expected) in &planner.guards {
        let sql = sql.get(*subspace);
        stmts.push(match expected {
            None => stmt(&sql.guard_absent, [hex_param(key)]),
            Some(Stored::Present) => stmt(&sql.guard_exists, [hex_param(key)]),
            Some(Stored::Bytes(value)) => {
                stmt(&sql.guard_value, [hex_param(key), hex_param(value)])
            }
            Some(Stored::Int(value)) => {
                stmt(&sql.guard_counter, [hex_param(key), Json::from(*value)])
            }
        });
    }
    stmts.extend(planner.stmts);

    Ok(Plan::Ready(stmts))
}

impl Planner<'_> {
    fn is_cleared(&self, subspace: Subspace, key: &[u8]) -> bool {
        self.cleared
            .iter()
            .any(|(cleared, from, to)| *cleared == subspace && key >= from.as_slice() && key < to.as_slice())
    }

    /// Returns the stored value as of the start of the transaction, recording
    /// a guard for it, or `None` (and records the key as missing) if it has not
    /// been read yet.
    fn snapshot_value(&mut self, subspace: Subspace, key: &[u8]) -> Option<Option<Stored>> {
        let snapshot_key = (subspace, key.to_vec());
        match self.snapshot.values.get(&snapshot_key) {
            Some(value) => {
                if self.guarded.insert(snapshot_key.clone()) {
                    self.guards.push((snapshot_key, value.clone()));
                }
                Some(value.clone())
            }
            None => {
                if self.missing_set.insert(snapshot_key.clone()) {
                    self.missing.push(snapshot_key);
                }
                None
            }
        }
    }

    /// Current value as seen by this batch. Outer `None` means "not read yet".
    fn read_bytes(&mut self, subspace: Subspace, key: &[u8]) -> Option<Option<Vec<u8>>> {
        match self.overlay.get(&(subspace, key.to_vec())) {
            Some(Overlay::Value(value)) => return Some(value.clone()),
            Some(Overlay::CounterAbs(_) | Overlay::CounterDelta(_)) => {
                return self
                    .read_counter(subspace, key)
                    .map(|value| Some(value.to_le_bytes().to_vec()));
            }
            None => {}
        }
        if self.is_cleared(subspace, key) {
            return Some(None);
        }
        self.snapshot_value(subspace, key).map(|value| match value {
            Some(Stored::Bytes(bytes)) => Some(bytes),
            Some(Stored::Int(value)) => Some(value.to_le_bytes().to_vec()),
            Some(Stored::Present) => Some(Vec::new()),
            None => None,
        })
    }

    /// Current counter value as seen by this batch (0 when absent). `None`
    /// means "not read yet".
    fn read_counter(&mut self, subspace: Subspace, key: &[u8]) -> Option<i64> {
        let delta = match self.overlay.get(&(subspace, key.to_vec())) {
            Some(Overlay::CounterAbs(value)) => return Some(*value),
            Some(Overlay::Value(value)) => return Some(value.as_deref().map_or(0, decode_le)),
            Some(Overlay::CounterDelta(delta)) => *delta,
            None => 0,
        };
        if self.is_cleared(subspace, key) {
            return Some(delta);
        }
        self.snapshot_value(subspace, key).map(|value| {
            delta
                + match value {
                    Some(Stored::Int(value)) => value,
                    Some(Stored::Bytes(bytes)) => decode_le(&bytes),
                    Some(Stored::Present) | None => 0,
                }
        })
    }

    fn set(&mut self, subspace: Subspace, key: &[u8], value: Option<&[u8]>) {
        let stmts = self.sql.get(subspace);
        match value {
            Some(value) if matches!(subspace.shape(), Shape::Presence) => {
                self.stmts
                    .push(stmt(&stmts.insert_presence, [hex_param(key)]));
                self.overlay
                    .insert((subspace, key.to_vec()), Overlay::Value(Some(value.to_vec())));
            }
            Some(value) => {
                self.stmts.push(stmt(
                    &stmts.upsert_value,
                    [hex_param(key), hex_param(value)],
                ));
                self.overlay
                    .insert((subspace, key.to_vec()), Overlay::Value(Some(value.to_vec())));
            }
            None => {
                self.stmts.push(stmt(&stmts.delete_key, [hex_param(key)]));
                self.overlay
                    .insert((subspace, key.to_vec()), Overlay::Value(None));
            }
        }
    }

    fn increment(&mut self, subspace: Subspace, key: &[u8], by: i64) {
        self.stmts.push(stmt(
            &self.sql.get(subspace).increment,
            [hex_param(key), Json::from(by)],
        ));
    }

    fn atomic_add(&mut self, subspace: Subspace, key: &[u8], by: i64) {
        let stmts = self.sql.get(subspace);
        let row_created = by >= 0;
        if row_created {
            self.stmts
                .push(stmt(&stmts.increment, [hex_param(key), Json::from(by)]));
        } else {
            self.stmts
                .push(stmt(&stmts.decrement, [Json::from(by), hex_param(key)]));
        }

        let overlay_key = (subspace, key.to_vec());
        let next = match self.overlay.get(&overlay_key) {
            Some(Overlay::CounterAbs(value)) => Overlay::CounterAbs(value + by),
            Some(Overlay::CounterDelta(delta)) => Overlay::CounterDelta(delta + by),
            Some(Overlay::Value(Some(bytes))) => Overlay::CounterAbs(decode_le(bytes) + by),
            Some(Overlay::Value(None)) => Overlay::CounterAbs(if row_created { by } else { 0 }),
            None if self.is_cleared(subspace, key) => {
                Overlay::CounterAbs(if row_created { by } else { 0 })
            }
            None => Overlay::CounterDelta(by),
        };
        self.overlay.insert(overlay_key, next);
    }
}

fn decode_le(bytes: &[u8]) -> i64 {
    bytes
        .try_into()
        .map(i64::from_le_bytes)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planner<'s>(sql: &'s SqlStatements, snapshot: &'s Snapshot) -> Planner<'s> {
        Planner {
            sql,
            snapshot,
            overlay: AHashMap::new(),
            cleared: Vec::new(),
            guards: Vec::new(),
            guarded: AHashSet::new(),
            missing: Vec::new(),
            missing_set: AHashSet::new(),
            stmts: Vec::new(),
        }
    }

    #[test]
    fn missing_reads_are_collected_once() {
        let sql = SqlStatements::new();
        let snapshot = Snapshot::default();
        let mut planner = planner(&sql, &snapshot);
        assert_eq!(planner.read_bytes(Subspace::Property, b"a"), None);
        assert_eq!(planner.read_bytes(Subspace::Property, b"a"), None);
        assert_eq!(planner.read_counter(Subspace::Counter, b"c"), None);
        assert_eq!(planner.missing.len(), 2);
        assert!(planner.guards.is_empty());
    }

    #[test]
    fn snapshot_reads_add_guards_and_overlay_wins() {
        let sql = SqlStatements::new();
        let mut snapshot = Snapshot::default();
        snapshot.values.insert(
            (Subspace::Property, b"a".to_vec()),
            Some(Stored::Bytes(b"old".to_vec())),
        );
        snapshot
            .values
            .insert((Subspace::Counter, b"c".to_vec()), Some(Stored::Int(10)));
        snapshot
            .values
            .insert((Subspace::Property, b"z".to_vec()), None);
        let mut planner = planner(&sql, &snapshot);

        assert_eq!(
            planner.read_bytes(Subspace::Property, b"a"),
            Some(Some(b"old".to_vec()))
        );
        planner.set(Subspace::Property, b"a", Some(b"new"));
        assert_eq!(
            planner.read_bytes(Subspace::Property, b"a"),
            Some(Some(b"new".to_vec()))
        );
        assert_eq!(planner.read_bytes(Subspace::Property, b"z"), Some(None));

        planner.atomic_add(Subspace::Counter, b"c", 5);
        assert_eq!(planner.read_counter(Subspace::Counter, b"c"), Some(15));
        planner.atomic_add(Subspace::Counter, b"c", -3);
        assert_eq!(planner.read_counter(Subspace::Counter, b"c"), Some(12));

        // One guard per snapshot key, regardless of how often it was read.
        assert_eq!(planner.guards.len(), 3);
        assert!(planner.missing.is_empty());
    }

    #[test]
    fn cleared_ranges_hide_snapshot_values() {
        let sql = SqlStatements::new();
        let mut snapshot = Snapshot::default();
        snapshot.values.insert(
            (Subspace::Property, b"b".to_vec()),
            Some(Stored::Bytes(b"x".to_vec())),
        );
        let mut planner = planner(&sql, &snapshot);
        planner.set(Subspace::Property, b"b", Some(b"y"));
        planner.overlay.clear();
        planner
            .cleared
            .push((Subspace::Property, b"a".to_vec(), b"c".to_vec()));
        assert_eq!(planner.read_bytes(Subspace::Property, b"b"), Some(None));
        assert!(planner.guards.is_empty());
        planner.atomic_add(Subspace::Property, b"b", 2);
        assert_eq!(planner.read_counter(Subspace::Property, b"b"), Some(2));
    }
}
