//! Sketches and aggregate states against the oracle (plan HE1 Task 29). The
//! expected answers are clickhouse-server 26.9.2.8's, captured by
//! `scripts/house/capture-t29-fixtures.sh` into `fixtures/t29_oracle.jsonl`
//! and `fixtures/t29_amt.jsonl`; the oracle job runs the corpus
//! (`corpus/he1/29`).
//!
//! Each answer's types and rows are compared (the column names are the front
//! end's, Task 22's).

// `unwrap_used` is a warning and CI runs `-D warnings`; tests unwrap freely.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Schema;
use datafusion::datasource::MemTable;
use loams_house_engine::Engine;
use loams_house_engine::catalog::Table;
use loams_house_types::arrow::to_arrow;
use loams_house_types::text::TextSettings;

const FIXTURE: &str = include_str!("fixtures/t29_oracle.jsonl");
const AMT: &str = include_str!("fixtures/t29_amt.jsonl");

/// The lines of a `JSONCompactEachRowWithNamesAndTypes` answer as JSON
/// values.
fn rows(text: &str) -> Vec<serde_json::Value> {
    text.lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{l}: {e}")))
        .collect()
}

async fn answer(engine: &Engine, sql: &str) -> Result<Vec<serde_json::Value>, i32> {
    answer_or_error(engine, sql).await.map_err(|e| e.code)
}

async fn answer_or_error(
    engine: &Engine,
    sql: &str,
) -> Result<Vec<serde_json::Value>, loams_house_types::ChError> {
    let a = engine.query(sql, &[], &[], "default").await?;
    let columns = loams_house_formats::columns(&a.schema).unwrap();
    let mut out = Vec::new();
    loams_house_formats::json_compact::write(
        &columns,
        &a.batches,
        &TextSettings::default(),
        &mut out,
    )
    .unwrap();
    Ok(rows(&String::from_utf8(out).unwrap()))
}

#[derive(Debug)]
struct Case {
    query: String,
    output: Option<String>,
    error: Option<i32>,
}

fn case(line: &str) -> Case {
    let v: serde_json::Value = serde_json::from_str(line).unwrap();
    Case {
        query: v["query"].as_str().unwrap().to_string(),
        output: v["output"].as_str().map(str::to_string),
        error: v["error"].as_i64().map(|c| c as i32),
    }
}

/// The fixture's cases whose query passes `keep`.
fn cases(keep: impl Fn(&str) -> bool) -> Vec<Case> {
    FIXTURE
        .lines()
        .map(case)
        .filter(|c| keep(&c.query))
        .collect()
}

/// Runs `cases` and returns the mismatches (types and rows; names skipped).
async fn check(engine: &Engine, cases: &[Case]) -> Vec<String> {
    let mut problems = Vec::new();
    for c in cases {
        let got = answer_or_error(engine, &c.query).await;
        match (&c.output, &c.error, got) {
            (Some(want), _, Ok(got)) => {
                let want = rows(want);
                if got.get(1..) != want.get(1..) {
                    problems.push(format!(
                        "{}\n  engine: {:?}\n  oracle: {:?}",
                        c.query,
                        got.get(1..),
                        want.get(1..)
                    ));
                }
            }
            (Some(_), _, Err(e)) => {
                problems.push(format!("{}\n  engine: {e}", c.query));
            }
            (None, Some(want), Err(e)) => {
                if e.code != *want {
                    problems.push(format!("{}\n  engine: {e}, oracle: error {want}", c.query));
                }
            }
            (None, Some(want), Ok(got)) => {
                problems.push(format!(
                    "{}\n  engine: {got:?}, oracle: error {want}",
                    c.query
                ));
            }
            (None, None, _) => problems.push(format!("{}: a fixture without an answer", c.query)),
        }
    }
    problems
}

fn is_state(q: &str) -> bool {
    q.contains("State(") && !q.contains("Merge")
}

#[tokio::test]
async fn states_are_byte_identical_to_the_oracle() {
    let engine = Engine::new();
    let cases = cases(is_state);
    assert!(cases.len() >= 65, "{}", cases.len());
    // D1800 as amended 2026-12-05 (Langfuse): `sumMap`, `maxMap` and
    // `groupUniqArrayArray`, whose states are written in their hash
    // containers' order (R29.10).
    for f in [
        "sumMapState(map(",
        "maxMapState(map(",
        "sumMapState([",
        "groupUniqArrayArrayState(",
    ] {
        assert!(cases.iter().any(|c| c.query.contains(f)), "{f}");
    }
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test]
async fn uniq_matches_the_oracle_above_the_sampling_threshold() {
    let engine = Engine::new();
    let cases = cases(|q| !is_state(q) && q.starts_with("SELECT uniq"));
    assert!(cases.len() >= 7, "{}", cases.len());
    assert!(cases.iter().any(|c| c.query.contains("numbers(1000000)")));
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test]
async fn quantiles_match_the_oracle() {
    let engine = Engine::new();
    let cases = cases(|q| {
        !is_state(q)
            && !q.contains("Merge")
            && (q.starts_with("SELECT quantile") || q.starts_with("SELECT toTypeName(quantile"))
    });
    assert!(cases.len() >= 14, "{}", cases.len());
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// `sumMap`, `maxMap` and `groupUniqArray`'s answers, `groupUniqArray`'s in
/// ClickHouse's hash set's order (R29.10).
#[tokio::test]
async fn maps_and_group_uniq_array_match_the_oracle() {
    let engine = Engine::new();
    let cases = cases(|q| {
        !q.contains("State(")
            && !q.contains("Merge")
            && (q.starts_with("SELECT sumMap") || q.contains("groupUniqArray"))
    });
    assert!(cases.len() >= 4, "{}", cases.len());
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test]
async fn merges_and_finalize_match_the_oracle() {
    let engine = Engine::new();
    let cases = cases(|q| q.contains("Merge") || q.contains("finalizeAggregation"));
    assert!(cases.len() >= 17, "{}", cases.len());
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// An `AggregatingMergeTree` table written by ClickHouse in three inserts
/// and never merged, its states stored as ClickHouse wrote them (as the chDB
/// House stores them, R9.14), read with `-Merge`, `finalizeAggregation` and
/// plain aggregates.
#[tokio::test]
async fn chdb_written_states_merge() {
    let mut lines = AMT.lines();
    let columns: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let data: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let columns: Vec<(String, String)> = columns["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c[0].as_str().unwrap().to_string(),
                c[1].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let rows = data["rows"].as_array().unwrap();
    assert!(rows.len() >= 9);
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, (name, ty)) in columns.iter().enumerate() {
        let t = loams_house_types::parse(ty).unwrap();
        fields.push(to_arrow(name, &t).unwrap());
        let values = rows.iter().map(|r| r[i].as_str().unwrap());
        if ty == "String" {
            arrays.push(Arc::new(StringArray::from_iter_values(values)));
        } else {
            let bytes: Vec<Vec<u8>> = values.map(unhex).collect();
            arrays.push(Arc::new(BinaryArray::from_iter_values(bytes)));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let engine = Engine::new();
    engine.catalog.insert(
        "default",
        "t29_amt",
        Table {
            data: Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
            engine: "AggregatingMergeTree".into(),
            sorting_key: "k".into(),
        },
    );
    let cases: Vec<Case> = lines.map(case).collect();
    assert!(cases.len() >= 10);
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test]
async fn errors_match_the_oracle() {
    let engine = Engine::new();
    let cases = cases(|_| true)
        .into_iter()
        .filter(|c| c.error.is_some())
        .collect::<Vec<_>>();
    assert!(cases.len() >= 10, "{}", cases.len());
    let problems = check(&engine, &cases).await;
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// States the engine does not write are `48`, never another function's
/// bytes.
#[tokio::test]
async fn other_states_are_not_implemented() {
    let engine = Engine::new();
    for q in [
        "SELECT uniqExactState(number) FROM numbers(3)",
        "SELECT avgState(number) FROM numbers(3)",
        "SELECT quantileExactState(number) FROM numbers(3)",
        "SELECT groupUniqArrayState(number) FROM numbers(3)",
        "SELECT groupUniqArrayArrayState([number]) FROM numbers(3)",
        "SELECT minMapState([number], [number]) FROM numbers(3)",
        "SELECT sumMapState(map(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), number)) FROM numbers(3)",
        "SELECT sumMapState([toNullable(number)], [number]) FROM numbers(3)",
        "SELECT quantileTDigest(number) FROM numbers(3)",
        "SELECT uniqCombined(number) FROM numbers(3)",
    ] {
        assert_eq!(answer(&engine, q).await.err(), Some(48), "{q}");
    }
}
