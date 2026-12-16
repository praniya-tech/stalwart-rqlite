/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! Blob storage in rqlite.
//!
//! This works, but every blob is replicated through the Raft log and sent as
//! hex encoded JSON. For production clusters configure a dedicated blob store
//! (S3 compatible object storage or a shared filesystem) instead.

use super::{
    RqliteStore,
    client::{hex_column, hex_param, stmt},
};
use crate::Subspace;
use serde_json::Value as Json;
use std::ops::Range;
use trc::AddContext;

impl RqliteStore {
    pub(crate) async fn get_blob(
        &self,
        key: &[u8],
        range: Range<usize>,
    ) -> trc::Result<Option<Vec<u8>>> {
        let table = self.sql.get(Subspace::Blobs).table;
        let query = if range.start == 0 && range.end == usize::MAX {
            stmt(
                &format!("SELECT hex(v) FROM {table} WHERE k = unhex(?)"),
                [hex_param(key)],
            )
        } else {
            // substr() on a BLOB counts bytes and is 1-indexed.
            let length = range.end.saturating_sub(range.start).min(i64::MAX as usize);
            stmt(
                &format!("SELECT hex(substr(v, ?, ?)) FROM {table} WHERE k = unhex(?)"),
                [
                    Json::from(range.start as u64 + 1),
                    Json::from(length as u64),
                    hex_param(key),
                ],
            )
        };

        let rows = self
            .client
            .query(&[query])
            .await
            .caused_by(trc::location!())?;
        match rows.first().and_then(|rows| rows.values.first()) {
            Some(row) => hex_column(row, 0).map(Some),
            None => Ok(None),
        }
    }

    pub(crate) async fn put_blob(&self, key: &[u8], data: Vec<u8>) -> trc::Result<()> {
        self.client
            .execute(
                &[stmt(
                    &self.sql.get(Subspace::Blobs).upsert_value,
                    [hex_param(key), hex_param(&data)],
                )],
                false,
            )
            .await
            .map(|_| ())
            .caused_by(trc::location!())
    }

    pub(crate) async fn delete_blob(&self, key: &[u8]) -> trc::Result<bool> {
        self.client
            .execute(
                &[stmt(&self.sql.get(Subspace::Blobs).delete_key, [hex_param(key)])],
                false,
            )
            .await
            .map(|affected| affected.first().is_some_and(|rows| *rows > 0))
            .caused_by(trc::location!())
    }
}
