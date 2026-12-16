/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

//! Arbitrary SQL queries, used by SQL directory and lookup stores.

use super::{RqliteStore, client::Rows, into_error};
use crate::{IntoRows, QueryResult, QueryType, Value};
use encodify::base64::STANDARD;
use serde_json::Value as Json;

impl RqliteStore {
    pub(crate) async fn sql_query<T: QueryResult>(
        &self,
        query: &str,
        params: &[Value<'_>],
    ) -> trc::Result<T> {
        let mut statement = Vec::with_capacity(params.len() + 1);
        statement.push(Json::String(query.to_string()));
        for param in params {
            statement.push(match param {
                Value::Integer(value) => Json::from(*value),
                Value::Bool(value) => Json::from(*value),
                Value::Float(value) => Json::from(*value),
                Value::Text(value) => Json::String(value.to_string()),
                Value::Null => Json::Null,
                Value::Blob(_) => {
                    return Err(trc::StoreEvent::NotSupported
                        .into_err()
                        .details("BLOB query parameters are not supported by the rqlite store"));
                }
            });
        }
        let statement = [Json::Array(statement)];

        match T::query_type() {
            QueryType::Execute => {
                let affected = self.client.execute(&statement, false).await?;
                Ok(T::from_exec(
                    affected.first().copied().unwrap_or_default() as usize
                ))
            }
            QueryType::Exists => {
                let rows = self.client.query(&statement).await?;
                Ok(T::from_exists(
                    rows.first().is_some_and(|rows| !rows.values.is_empty()),
                ))
            }
            QueryType::QueryOne => Ok(T::from_query_one(self.query_rows(&statement).await?)),
            QueryType::QueryAll => Ok(T::from_query_all(self.query_rows(&statement).await?)),
        }
    }

    async fn query_rows(&self, statement: &[Json]) -> trc::Result<RqliteRows> {
        let rows = self
            .client
            .query(statement)
            .await?
            .into_iter()
            .next()
            .unwrap_or_default();
        RqliteRows::try_from(rows)
    }
}

pub(crate) struct RqliteRows {
    names: Vec<String>,
    rows: Vec<crate::Row>,
}

impl TryFrom<Rows> for RqliteRows {
    type Error = trc::Error;

    fn try_from(rows: Rows) -> Result<Self, Self::Error> {
        let Rows {
            columns,
            types,
            values,
        } = rows;
        let rows = values
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .enumerate()
                    .map(|(idx, value)| {
                        convert_value(value, types.get(idx).map(String::as_str).unwrap_or(""))
                    })
                    .collect::<trc::Result<Vec<_>>>()
                    .map(|values| crate::Row { values })
            })
            .collect::<trc::Result<Vec<_>>>()?;

        Ok(RqliteRows {
            names: columns,
            rows,
        })
    }
}

fn convert_value(value: Json, column_type: &str) -> trc::Result<Value<'static>> {
    Ok(match value {
        Json::Null => Value::Null,
        Json::Bool(value) => Value::Bool(value),
        Json::Number(number) => match number.as_i64() {
            Some(value) => Value::Integer(value),
            None => Value::Float(number.as_f64().unwrap_or_default()),
        },
        Json::String(text) if column_type.eq_ignore_ascii_case("blob") => Value::Blob(
            STANDARD
                .decode(text.as_bytes())
                .map_err(|_| into_error("Invalid base64 BLOB returned by rqlite"))?
                .into(),
        ),
        Json::String(text) => Value::Text(text.into()),
        other => Value::Text(other.to_string().into()),
    })
}

impl IntoRows for RqliteRows {
    fn into_row(self) -> Option<crate::Row> {
        self.rows.into_iter().next()
    }

    fn into_rows(self) -> crate::Rows {
        crate::Rows { rows: self.rows }
    }

    fn into_named_rows(self) -> crate::NamedRows {
        crate::NamedRows {
            names: self.names,
            rows: self.rows,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn convert_rows() {
        let rows = Rows {
            columns: vec!["name".into(), "n".into(), "b".into(), "f".into()],
            types: vec!["text".into(), "integer".into(), "blob".into(), "real".into()],
            values: vec![vec![json!("joe"), json!(3), json!("AAE="), json!(1.5)]],
        };
        let rows = RqliteRows::try_from(rows).unwrap().into_named_rows();
        assert_eq!(rows.names, vec!["name", "n", "b", "f"]);
        assert_eq!(
            rows.rows[0].values,
            vec![
                Value::Text("joe".into()),
                Value::Integer(3),
                Value::Blob(vec![0u8, 1].into()),
                Value::Float(1.5),
            ]
        );
    }
}
