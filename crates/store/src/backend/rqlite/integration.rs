/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! Integration tests against a running rqlite node or cluster.
//!
//! Skipped unless `RQLITE_TEST_URL` is set, for example:
//!
//! ```sh
//! podman run -d --rm -p 4001:4001 docker.io/rqlite/rqlite
//! RQLITE_TEST_URL=http://127.0.0.1:4001 cargo test -p store --features rqlite rqlite
//! ```

use super::RqliteStore;
use crate::{
    IterateParams, Store, ValueKey,
    write::{BatchBuilder, MergeResult, ValueClass},
};
use ::registry::{schema::structs, types::map::Map};
use std::time::{SystemTime, UNIX_EPOCH};
use types::collection::Collection;

fn test_url() -> Option<String> {
    std::env::var("RQLITE_TEST_URL")
        .ok()
        .filter(|url| !url.is_empty())
}

async fn open(url: String) -> Store {
    let config = structs::RqliteStore {
        urls: Map::new(vec![url]),
        ..Default::default()
    };
    let store = RqliteStore::open(config).await.unwrap();
    store.create_tables().await.unwrap();
    store
}

/// A fresh account id per run so repeated runs don't interfere.
fn unique_account_id() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    (nanos >> 1) | 1
}

fn key(account_id: u32, document_id: u32, property: u8) -> ValueKey<ValueClass> {
    ValueKey {
        account_id,
        collection: u8::from(Collection::Email),
        document_id,
        class: ValueClass::Property(property),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rqlite_concurrent_merges_are_serialized() {
    let Some(url) = test_url() else {
        eprintln!("RQLITE_TEST_URL not set, skipping");
        return;
    };
    let store = open(url).await;
    let account_id = unique_account_id();
    const TASKS: u64 = 25;

    let mut handles = Vec::new();
    for _ in 0..TASKS {
        let store = store.clone();
        handles.push(tokio::spawn(async move {
            let mut batch = BatchBuilder::new();
            batch
                .with_account_id(account_id)
                .with_collection(Collection::Email)
                .with_document(1)
                .merge_fnc(ValueClass::Property(250), |_, current| {
                    let value = match current {
                        Some(bytes) => u64::from_be_bytes(bytes.try_into().unwrap()),
                        None => 0,
                    };
                    Ok(MergeResult::Update((value + 1).to_be_bytes().to_vec()))
                });
            store.write_batch(&mut batch).await.unwrap();
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let value: Option<u64> = store.get_value(key(account_id, 1, 250)).await.unwrap();
    assert_eq!(value, Some(TASKS), "lost update under concurrency");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqlite_crud_assert_and_paginated_iterate() {
    let Some(url) = test_url() else {
        eprintln!("RQLITE_TEST_URL not set, skipping");
        return;
    };
    let store = open(url).await;
    let account_id = unique_account_id();
    const DOCUMENTS: u32 = 2_345; // more than two pages

    let mut batch = BatchBuilder::new();
    batch
        .with_account_id(account_id)
        .with_collection(Collection::Email);
    for document_id in 0..DOCUMENTS {
        batch
            .with_document(document_id)
            .set(ValueClass::Property(251), (document_id as u64).to_be_bytes());
    }
    store.write_batch(&mut batch).await.unwrap();

    // Point reads.
    let value: Option<u64> = store
        .get_value(key(account_id, 1234, 251))
        .await
        .unwrap();
    assert_eq!(value, Some(1234));
    assert!(store.key_exists(key(account_id, 7, 251)).await.unwrap());
    assert!(!store.key_exists(key(account_id, DOCUMENTS, 251)).await.unwrap());

    // Ascending and descending scans across page boundaries.
    for ascending in [true, false] {
        let mut seen = Vec::new();
        store
            .iterate(
                IterateParams::new(
                    key(account_id, 0, 251),
                    key(account_id, u32::MAX, 251),
                )
                .set_ascending(ascending),
                |_, value| {
                    seen.push(u64::from_be_bytes(value.try_into().unwrap()));
                    Ok(true)
                },
            )
            .await
            .unwrap();
        let mut expected = (0..DOCUMENTS as u64).collect::<Vec<_>>();
        if !ascending {
            expected.reverse();
        }
        assert_eq!(seen, expected);
    }

    // Limited scans stop early.
    let mut count = 0;
    store
        .iterate(
            IterateParams::new(key(account_id, 0, 251), key(account_id, u32::MAX, 251))
                .limit(1500),
            |_, _| {
                count += 1;
                Ok(true)
            },
        )
        .await
        .unwrap();
    assert_eq!(count, 1500);

    // A failing assert rejects the whole batch.
    let mut batch = BatchBuilder::new();
    batch
        .with_account_id(account_id)
        .with_collection(Collection::Email)
        .with_document(5)
        .assert_value(ValueClass::Property(251), 999u64)
        .clear(ValueClass::Property(251));
    assert!(store.write_batch(&mut batch).await.is_err());
    assert!(store.key_exists(key(account_id, 5, 251)).await.unwrap());

    // A matching assert lets it through.
    let mut batch = BatchBuilder::new();
    batch
        .with_account_id(account_id)
        .with_collection(Collection::Email)
        .with_document(5)
        .assert_value(ValueClass::Property(251), 5u64)
        .clear(ValueClass::Property(251));
    store.write_batch(&mut batch).await.unwrap();
    assert!(!store.key_exists(key(account_id, 5, 251)).await.unwrap());
}
