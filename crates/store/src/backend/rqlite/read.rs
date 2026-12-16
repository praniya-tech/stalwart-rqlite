/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

use super::{
    RqliteStore,
    client::{hex_column, hex_param, int_column, stmt},
};
use crate::{
    Deserialize, Fetch, IterateParams, Key, ValueKey, backend::ValueColumn, write::ValueClass,
};
use serde_json::Value as Json;

/// Rows fetched per request when iterating a range.
pub(crate) const PAGE_SIZE: u32 = 1000;
/// Ranges combined into one request by `iterate_many`.
const RANGES_PER_REQUEST: usize = 64;

impl RqliteStore {
    pub(crate) async fn get_value<U>(&self, key: impl Key) -> trc::Result<Option<U>>
    where
        U: Deserialize + 'static,
    {
        let subspace = key.subspace();
        let key = key.serialize(0);
        let rows = self
            .client
            .query(&[stmt(&self.sql.get(subspace).get_value, [hex_param(&key)])])
            .await?;

        match rows.first().and_then(|rows| rows.values.first()) {
            Some(row) => U::deserialize_with_key(&key, &hex_column(row, 0)?).map(Some),
            None => Ok(None),
        }
    }

    pub(crate) async fn key_exists(&self, key: impl Key) -> trc::Result<bool> {
        let subspace = key.subspace();
        let key = key.serialize(0);
        let rows = self
            .client
            .query(&[stmt(&self.sql.get(subspace).key_exists, [hex_param(&key)])])
            .await?;

        Ok(rows.first().is_some_and(|rows| !rows.values.is_empty()))
    }

    pub(crate) async fn iterate<T: Key>(
        &self,
        params: IterateParams<T>,
        mut cb: impl for<'x> FnMut(&'x [u8], &'x [u8]) -> trc::Result<bool> + Sync + Send,
    ) -> trc::Result<()> {
        let mut remaining = match params.fetch {
            Fetch::Limit(rows) => u64::from(rows),
            Fetch::All | Fetch::Expect(_) => u64::MAX,
        };
        if remaining == 0 {
            return Ok(());
        }

        let subspace = params.begin.subspace();
        let column = ValueColumn::new(params.values, subspace);
        let stmts = self.sql.get(subspace);
        let first_sql = stmts.range(params.ascending, column, false, true);
        let next_sql = stmts.range(params.ascending, column, true, true);
        let mut begin = params.begin.serialize(0);
        let mut end = params.end.serialize(0);
        let mut first = true;

        loop {
            let page = remaining.min(u64::from(PAGE_SIZE));
            let sql = if first { &first_sql } else { &next_sql };
            let rows = self
                .client
                .query(&[stmt(
                    sql,
                    [hex_param(&begin), hex_param(&end), Json::from(page)],
                )])
                .await?
                .into_iter()
                .next()
                .unwrap_or_default();
            first = false;

            let fetched = rows.values.len() as u64;
            let mut last_key = None;
            for row in &rows.values {
                let key = hex_column(row, 0)?;
                let counter;
                let bytes;
                let value = match column {
                    ValueColumn::Skip => b"".as_slice(),
                    ValueColumn::Bytes => {
                        bytes = hex_column(row, 1)?;
                        bytes.as_slice()
                    }
                    ValueColumn::Counter => {
                        counter = int_column(row, 1)?.to_le_bytes();
                        counter.as_slice()
                    }
                };

                remaining -= 1;
                if !cb(&key, value)? || remaining == 0 {
                    return Ok(());
                }
                last_key = Some(key);
            }

            match last_key {
                Some(last_key) if fetched == page => {
                    if params.ascending {
                        begin = last_key;
                    } else {
                        end = last_key;
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    pub(crate) async fn iterate_many<T: Key>(
        &self,
        ranges: Vec<IterateParams<T>>,
        mut cb: impl for<'x> FnMut(&'x [u8], &'x [u8]) -> trc::Result<bool> + Sync + Send,
    ) -> trc::Result<()> {
        let Some(first) = ranges.first() else {
            return Ok(());
        };
        let subspace = first.begin.subspace();
        let column = ValueColumn::new(first.values, subspace);
        let sql = self.sql.get(subspace).range(true, column, false, false);

        for chunk in ranges.chunks(RANGES_PER_REQUEST) {
            let stmts = chunk
                .iter()
                .map(|params| {
                    stmt(
                        &sql,
                        [
                            hex_param(&params.begin.serialize(0)),
                            hex_param(&params.end.serialize(0)),
                        ],
                    )
                })
                .collect::<Vec<_>>();

            for rows in self.client.query(&stmts).await? {
                for row in &rows.values {
                    let key = hex_column(row, 0)?;
                    let counter;
                    let bytes;
                    let value = match column {
                        ValueColumn::Skip => b"".as_slice(),
                        ValueColumn::Bytes => {
                            bytes = hex_column(row, 1)?;
                            bytes.as_slice()
                        }
                        ValueColumn::Counter => {
                            counter = int_column(row, 1)?.to_le_bytes();
                            counter.as_slice()
                        }
                    };

                    if !cb(&key, value)? {
                        return Ok(());
                    }
                }
            }
        }

        Ok(())
    }

    pub(crate) async fn get_counter(
        &self,
        key: impl Into<ValueKey<ValueClass>> + Sync + Send,
    ) -> trc::Result<i64> {
        let key = key.into();
        let subspace = key.subspace();
        let key = key.serialize(0);
        let rows = self
            .client
            .query(&[stmt(&self.sql.get(subspace).get_counter, [hex_param(&key)])])
            .await?;

        match rows.first().and_then(|rows| rows.values.first()) {
            Some(row) => int_column(row, 0),
            None => Ok(0),
        }
    }
}
