/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! SQL statements used by the rqlite backend.
//!
//! Binary keys and values are sent as hex strings and converted with
//! `unhex(?)` (SQLite >= 3.41), and read back with `hex(column)`, so the JSON
//! API never has to carry raw BLOBs.

use crate::{Subspace, backend::ValueColumn};

/// Table used by guard statements. Inserting `NULL` fails the `NOT NULL`
/// constraint, which aborts the surrounding transaction.
pub(crate) const GUARD_TABLE: &str = "_stalwart_guard";

pub(crate) struct SubspaceSql {
    pub(crate) table: &'static str,
    pub(crate) get_value: Box<str>,
    pub(crate) get_counter: Box<str>,
    pub(crate) key_exists: Box<str>,
    pub(crate) upsert_value: Box<str>,
    pub(crate) insert_presence: Box<str>,
    pub(crate) delete_key: Box<str>,
    pub(crate) increment: Box<str>,
    pub(crate) decrement: Box<str>,
    pub(crate) delete_range: Box<str>,
    pub(crate) purge_zero: Box<str>,
    /// Fails unless the row exists with exactly this (hex) value.
    pub(crate) guard_value: Box<str>,
    /// Fails unless the row exists with exactly this integer value.
    pub(crate) guard_counter: Box<str>,
    /// Fails unless the row exists.
    pub(crate) guard_exists: Box<str>,
    /// Fails if the row exists.
    pub(crate) guard_absent: Box<str>,
}

pub(crate) struct SqlStatements {
    statements: Box<[SubspaceSql]>,
}

impl SubspaceSql {
    fn new(subspace: Subspace) -> Self {
        let table = subspace.name();
        let guard = |condition: &str| {
            format!("INSERT INTO {GUARD_TABLE} (x) SELECT NULL WHERE {condition}").into_boxed_str()
        };

        Self {
            table,
            get_value: format!("SELECT hex(v) FROM {table} WHERE k = unhex(?)").into_boxed_str(),
            get_counter: format!("SELECT v FROM {table} WHERE k = unhex(?)").into_boxed_str(),
            key_exists: format!("SELECT 1 FROM {table} WHERE k = unhex(?)").into_boxed_str(),
            upsert_value: format!(
                "INSERT INTO {table} (k, v) VALUES (unhex(?), unhex(?)) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
            )
            .into_boxed_str(),
            insert_presence: format!("INSERT OR IGNORE INTO {table} (k) VALUES (unhex(?))")
                .into_boxed_str(),
            delete_key: format!("DELETE FROM {table} WHERE k = unhex(?)").into_boxed_str(),
            increment: format!(
                "INSERT INTO {table} (k, v) VALUES (unhex(?), ?) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v"
            )
            .into_boxed_str(),
            decrement: format!("UPDATE {table} SET v = v + ? WHERE k = unhex(?)").into_boxed_str(),
            delete_range: format!("DELETE FROM {table} WHERE k >= unhex(?) AND k < unhex(?)")
                .into_boxed_str(),
            purge_zero: format!("DELETE FROM {table} WHERE v = 0").into_boxed_str(),
            guard_value: guard(&format!(
                "NOT EXISTS (SELECT 1 FROM {table} WHERE k = unhex(?) AND v = unhex(?))"
            )),
            guard_counter: guard(&format!(
                "NOT EXISTS (SELECT 1 FROM {table} WHERE k = unhex(?) AND v = ?)"
            )),
            guard_exists: guard(&format!(
                "NOT EXISTS (SELECT 1 FROM {table} WHERE k = unhex(?))"
            )),
            guard_absent: guard(&format!("EXISTS (SELECT 1 FROM {table} WHERE k = unhex(?))")),
        }
    }

    /// Builds a range scan. Parameters: `begin`, `end` (both hex), and `LIMIT`
    /// when `limit` is set. When `after` is set the scan resumes after the
    /// key passed as the first parameter (exclusive) instead of including it.
    pub(crate) fn range(
        &self,
        ascending: bool,
        column: ValueColumn,
        after: bool,
        limit: bool,
    ) -> String {
        let table = self.table;
        let columns = match column {
            ValueColumn::Skip => "hex(k)",
            ValueColumn::Bytes => "hex(k), hex(v)",
            ValueColumn::Counter => "hex(k), v",
        };
        let (lower, upper, order) = match (ascending, after) {
            (true, false) => (">=", "<=", "ASC"),
            (true, true) => (">", "<=", "ASC"),
            (false, false) => (">=", "<=", "DESC"),
            (false, true) => (">=", "<", "DESC"),
        };
        // For descending continuation the resume key is the upper bound, so
        // parameters are always passed as (lower bound, upper bound).
        let limit = if limit { " LIMIT ?" } else { "" };
        format!(
            "SELECT {columns} FROM {table} WHERE k {lower} unhex(?) AND k {upper} unhex(?) ORDER BY k {order}{limit}"
        )
    }
}

impl SqlStatements {
    pub(crate) fn new() -> Self {
        Self {
            statements: Subspace::ALL
                .iter()
                .copied()
                .map(SubspaceSql::new)
                .collect(),
        }
    }

    #[inline(always)]
    pub(crate) fn get(&self, subspace: Subspace) -> &SubspaceSql {
        &self.statements[subspace.index()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_sql() {
        let sql = SqlStatements::new();
        let stmts = sql.get(Subspace::Property);
        let table = stmts.table;
        assert_eq!(
            stmts.range(true, ValueColumn::Bytes, false, true),
            format!(
                "SELECT hex(k), hex(v) FROM {table} WHERE k >= unhex(?) AND k <= unhex(?) ORDER BY k ASC LIMIT ?"
            )
        );
        assert_eq!(
            stmts.range(false, ValueColumn::Skip, true, false),
            format!(
                "SELECT hex(k) FROM {table} WHERE k >= unhex(?) AND k < unhex(?) ORDER BY k DESC"
            )
        );
        assert!(stmts.guard_value.starts_with("INSERT INTO _stalwart_guard"));
    }
}
