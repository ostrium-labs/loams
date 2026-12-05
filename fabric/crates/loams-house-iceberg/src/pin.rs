//! [`TablePin`]: one table of a statement, pinned to a metadata file and a
//! snapshot, with what the House's catalog knows about it as ClickHouse sees
//! it (plan HE1 Task 26). The front sends it in hsw1 v2 (Task 39), so the type
//! is `loams-house-ipc`'s (R39.1); its fields mirror `loams-house`'s `ReadPin`
//! plus what `views.rs` reads from the catalog. [`PinExt`] adds what needs
//! Iceberg's metadata or ClickHouse's types.

use std::collections::HashMap;

use datafusion::sql::sqlparser::dialect::ClickHouseDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use iceberg_engine::spec::TableMetadata;
use loams_house_types::{ChError, ChType};

/// Property: the engine, as `SHOW CREATE` prints it. A table without it was
/// made by another writer (`external`).
pub const PROP_ENGINE: &str = "loams.ch.engine";
/// Property: every column, as JSON (`ChColumn`s).
pub const PROP_TYPES: &str = "loams.ch.types";
/// Property: `ORDER BY`.
pub const PROP_ORDER_BY: &str = "loams.ch.order_by";
/// Property: `PRIMARY KEY`.
pub const PROP_PRIMARY_KEY: &str = "loams.ch.primary_key";
/// Property: `PARTITION BY`.
pub const PROP_PARTITION_BY: &str = "loams.ch.partition_by";
/// Property: the table `TTL` clause, as written (HE1 R9.12).
pub const PROP_TTL: &str = "loams.ch.ttl";

pub use loams_house_ipc::pin::{ChColumn, ChTableInfo, ReadMode, TablePin};

/// What the engine adds to the wire's [`TablePin`] (hsw1 v2, R39.1): the pin
/// of a metadata file, and the columns' parsed types. The pin itself lives in
/// `loams-house-ipc`, so the front builds it without the engine.
pub trait PinExt: Sized {
    /// The pin of `metadata`'s current snapshot, read from `metadata_file`,
    /// with the House's catalog properties (or, for another writer's table,
    /// ClickHouse types from its Iceberg schema).
    ///
    /// # Errors
    ///
    /// `loams.ch.types` that is not JSON.
    fn from_metadata(
        db: &str,
        name: &str,
        metadata_file: &str,
        metadata: &TableMetadata,
    ) -> Result<Self, ChError>;

    /// [`Self::from_metadata`] of a metadata file's bytes.
    ///
    /// # Errors
    ///
    /// Bytes that are not Iceberg table metadata.
    fn from_metadata_json(
        db: &str,
        name: &str,
        metadata_file: &str,
        bytes: &[u8],
    ) -> Result<Self, ChError>;

    /// The parsed ClickHouse type of every column, by name.
    ///
    /// # Errors
    ///
    /// A type that does not parse.
    fn types(&self) -> Result<HashMap<String, ChType>, ChError>;
}

impl PinExt for TablePin {
    fn from_metadata(
        db: &str,
        name: &str,
        metadata_file: &str,
        metadata: &TableMetadata,
    ) -> Result<Self, ChError> {
        let properties = metadata.properties();
        let get = |key: &str| properties.get(key).cloned().unwrap_or_default();
        let external = !properties.contains_key(PROP_ENGINE);
        let ch = if external {
            ChTableInfo {
                columns: metadata
                    .current_schema()
                    .as_struct()
                    .fields()
                    .iter()
                    .map(|f| ChColumn {
                        name: f.name.clone(),
                        ch_type: crate::encodings::from_iceberg(&f.field_type, f.required)
                            .to_string(),
                        ..ChColumn::default()
                    })
                    .collect(),
                engine: "Iceberg".to_string(),
                ..ChTableInfo::default()
            }
        } else {
            let columns: Vec<ChColumn> = serde_json::from_str(&get(PROP_TYPES)).map_err(|e| {
                ChError::bad_arguments(format!(
                    "Table {db}.{name}: its {PROP_TYPES} property is not readable: {e}"
                ))
            })?;
            ChTableInfo {
                columns,
                engine: get(PROP_ENGINE),
                order_by: get(PROP_ORDER_BY),
                primary_key: get(PROP_PRIMARY_KEY),
                partition_by: get(PROP_PARTITION_BY),
                ttl: get(PROP_TTL),
            }
        };
        Ok(Self {
            db: db.to_string(),
            name: name.to_string(),
            location: metadata.location().to_string(),
            metadata_file: metadata_file.to_string(),
            snapshot_id: metadata.current_snapshot_id(),
            ch,
            mode: ReadMode::Plain,
            external,
            lineage: false,
        })
    }

    fn from_metadata_json(
        db: &str,
        name: &str,
        metadata_file: &str,
        bytes: &[u8],
    ) -> Result<Self, ChError> {
        let metadata: TableMetadata = serde_json::from_slice(bytes).map_err(|e| {
            ChError::cannot_parse_text(format!("{metadata_file}: not Iceberg table metadata: {e}"))
        })?;
        Self::from_metadata(db, name, metadata_file, &metadata)
    }

    fn types(&self) -> Result<HashMap<String, ChType>, ChError> {
        self.ch
            .columns
            .iter()
            .map(|c| Ok((c.name.clone(), loams_house_types::parse(&c.ch_type)?)))
            .collect()
    }
}

/// One delete rule of a table `TTL` (HE1 R9.12).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlRule {
    /// When a row expires.
    pub expression: String,
    /// `WHERE …`.
    pub condition: Option<String>,
}

/// The delete rules of a `TTL` clause: `expr [DELETE] [WHERE cond]`,
/// comma-separated. A rule that moves (`TO DISK`, `TO VOLUME`), recompresses
/// or rolls up rows is `48`, as the House's DDL refuses it.
///
/// # Errors
///
/// `62` for text that is not a `TTL`; `48` for a rule that is not a delete.
pub fn ttl_rules(text: &str) -> Result<Vec<TtlRule>, ChError> {
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let tokens = Tokenizer::new(&ClickHouseDialect {}, text)
        .tokenize()
        .map_err(|e| ChError::syntax_error(format!("TTL: {e}")))?;
    let mut rules = Vec::new();
    let mut depth = 0i32;
    let mut current: Vec<Token> = Vec::new();
    let mut parts: Vec<Vec<Token>> = Vec::new();
    for token in tokens {
        match &token {
            Token::LParen | Token::LBracket => depth += 1,
            Token::RParen | Token::RBracket => depth -= 1,
            Token::Comma if depth == 0 => {
                parts.push(std::mem::take(&mut current));
                continue;
            }
            _ => {}
        }
        current.push(token);
    }
    parts.push(current);
    for part in parts {
        let mut depth = 0i32;
        let mut expression = String::new();
        let mut condition: Option<String> = None;
        let mut deleted = false;
        for token in part {
            match &token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen | Token::RBracket => depth -= 1,
                _ => {}
            }
            if depth == 0
                && let Token::Word(w) = &token
                && w.quote_style.is_none()
            {
                let upper = w.value.to_ascii_uppercase();
                match w.keyword {
                    _ if matches!(upper.as_str(), "TO" | "RECOMPRESS" | "GROUP") => {
                        return Err(ChError::not_implemented(format!(
                            "TTL … {} is not supported on lake tables: a TTL there deletes rows \
                             (HE1 R9.12)",
                            w.value.to_uppercase()
                        )));
                    }
                    Keyword::DELETE if condition.is_none() => {
                        deleted = true;
                        continue;
                    }
                    Keyword::WHERE if condition.is_none() => {
                        condition = Some(String::new());
                        continue;
                    }
                    _ => {}
                }
            }
            let text = token.to_string();
            match &mut condition {
                Some(c) => c.push_str(&text),
                None if !deleted => expression.push_str(&text),
                None => {
                    if !matches!(token, Token::Whitespace(_)) {
                        return Err(ChError::syntax_error(format!(
                            "TTL: unexpected {text} after DELETE"
                        )));
                    }
                }
            }
        }
        let expression = expression.trim().to_string();
        let condition = condition.map(|c| c.trim().to_string());
        if expression.is_empty() || condition.as_deref() == Some("") {
            return Err(ChError::syntax_error(format!("TTL: cannot read {text:?}")));
        }
        rules.push(TtlRule {
            expression,
            condition,
        });
    }
    Ok(rules)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_rules_split_at_top_level_commas() {
        let rules = ttl_rules("ts + toIntervalDay(1), toDate(d, 'UTC') DELETE WHERE x IN (1, 2)")
            .expect("rules");
        assert_eq!(
            rules,
            vec![
                TtlRule {
                    expression: "ts + toIntervalDay(1)".to_string(),
                    condition: None
                },
                TtlRule {
                    expression: "toDate(d, 'UTC')".to_string(),
                    condition: Some("x IN (1, 2)".to_string())
                },
            ]
        );
        assert!(ttl_rules("").expect("none").is_empty());
        assert_eq!(
            ttl_rules("d TO DISK 'x'").expect_err("move").code,
            48,
            "a move is not a delete"
        );
        assert_eq!(ttl_rules("d GROUP BY k").expect_err("rollup").code, 48);
    }

    #[test]
    fn a_pin_round_trips_through_json() {
        let pin = TablePin {
            db: "d".into(),
            name: "t".into(),
            location: "s3://b/t".into(),
            metadata_file: "s3://b/t/metadata/1.metadata.json".into(),
            snapshot_id: Some(7),
            ch: ChTableInfo {
                columns: vec![ChColumn {
                    name: "k".into(),
                    ch_type: "UInt64".into(),
                    ..ChColumn::default()
                }],
                engine: "MergeTree".into(),
                order_by: "k".into(),
                ..ChTableInfo::default()
            },
            mode: ReadMode::Sequenced,
            external: false,
            lineage: false,
        };
        let text = serde_json::to_string(&pin).expect("json");
        assert_eq!(serde_json::from_str::<TablePin>(&text).expect("back"), pin);
        // The House's `loams.ch.types` entries read as columns.
        let columns: Vec<ChColumn> = serde_json::from_str(
            r#"[{"name":"a","type":"UInt8","default_kind":"ALIAS","default_expression":"k + 1","comment":"c"}]"#,
        )
        .expect("columns");
        assert!(!columns[0].stored());
    }
}
