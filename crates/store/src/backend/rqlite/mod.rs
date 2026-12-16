/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! rqlite (<https://rqlite.io>) data store backend.
//!
//! Stalwart talks to an external `rqlited` process over its HTTP API. rqlite
//! does not support interactive transactions, so writes use optimistic
//! concurrency control: every value the batch reads is fetched first, the
//! batch is evaluated locally, and the resulting statements are sent as a
//! single atomic `/db/execute?transaction` request that starts with "guard"
//! statements asserting that the values read are still unchanged. A guard
//! failure aborts the transaction and the batch is retried.

use self::{client::RqliteClient, sql::SqlStatements};
use std::{fmt::Display, sync::Arc};

pub mod blob;
pub mod client;
pub mod leader;
pub mod lookup;
pub mod main;
pub mod read;
pub mod sql;
pub mod write;

#[cfg(test)]
mod integration;

pub struct RqliteStore {
    pub(crate) client: RqliteClient,
    pub(crate) sql: Arc<SqlStatements>,
}

#[inline(always)]
pub(crate) fn into_error(err: impl Display) -> trc::Error {
    trc::StoreEvent::RqliteError.reason(err)
}

const HEX: &[u8; 16] = b"0123456789abcdef";

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn hex_decode(text: &str) -> trc::Result<Vec<u8>> {
    fn nibble(ch: u8) -> Option<u8> {
        match ch {
            b'0'..=b'9' => Some(ch - b'0'),
            b'a'..=b'f' => Some(ch - b'a' + 10),
            b'A'..=b'F' => Some(ch - b'A' + 10),
            _ => None,
        }
    }

    let text = text.as_bytes();
    if text.len() % 2 != 0 {
        return Err(into_error("Invalid hex string length returned by rqlite"));
    }
    text.chunks_exact(2)
        .map(|pair| {
            nibble(pair[0])
                .zip(nibble(pair[1]))
                .map(|(hi, lo)| (hi << 4) | lo)
                .ok_or_else(|| into_error("Invalid hex string returned by rqlite"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrip() {
        let data = [0u8, 1, 0x7f, 0x80, 0xab, 0xff];
        let encoded = hex_encode(&data);
        assert_eq!(encoded, "00017f80abff");
        assert_eq!(hex_decode(&encoded).unwrap(), data);
        assert_eq!(hex_decode("00017F80ABFF").unwrap(), data);
        assert_eq!(hex_decode("").unwrap(), Vec::<u8>::new());
        assert!(hex_decode("abc").is_err());
        assert!(hex_decode("zz").is_err());
    }
}
