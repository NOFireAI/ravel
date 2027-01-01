//! Pruning on a predicate over a declared log body column (ADR-5699, issue
//! #5763): an object that lists the column's `(path, type)` pair drops the
//! blocks its indexes exclude, and any other object drops none.
//!
//! A module of `logs_body_columns.rs`, whose objects and executors it uses.

use std::cell::Cell;

use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatClock, CompatKeys, CompatView, FAMILY_COMPACTION_RECORD,
    FAMILY_RLOG, activate_family, create_compat,
};
use ravel_catalog::{AbsentPolicy, validate_or_adopt};
use ravel_logseg::body_path::{BODY_COLUMN_PREFIX, encode_body_path};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, MaintainCompatPolicy, compact_bucket,
};
use ravel_proto::sys::v1::{CompatFamily, CompatRecord};
use ravel_sql::esql::EsqlRun;

use super::*;

const ROWS: i64 = 16;
/// [`ROWS`] in blocks of two.
const BLOCKS: u64 = 8;

fn two_a_block() -> RlogConfig {
    RlogConfig {
        block_target_records: 2,
        ..RlogConfig::default()
    }
}

/// The `n` of row `i`: the row number, but 10 in both rows of block 5 and none
/// in block 7.
fn n_of(i: i64) -> Option<i64> {
    match i {
        11 => Some(10),
        14.. => None,
        _ => Some(i),
    }
}

/// Row `i`: [`n_of`], an `s` naming the block, and an `o.b` true in block 3
/// alone.
fn body(i: i64) -> String {
    let n = n_of(i).map_or(r#""none""#.to_string(), |n| n.to_string());
    format!(r#"{{"n":{n},"s":"v{}","o":{{"b":{}}}}}"#, i / 2, i / 2 == 3)
}

/// The rows of [`body`] at timestamps from `base`, each with its values in the
/// attributes `a_n`, `a_s` and `a_b` too.
fn rows_from(base: i64) -> Vec<LogRecord> {
    (0..ROWS)
        .map(|i| {
            let mut r = rec(base + i, &body(i));
            if let Some(n) = n_of(i) {
                r.attrs.push(("a_n".to_string(), AttrValue::I64(n)));
            }
            r.attrs
                .push(("a_s".to_string(), AttrValue::Str(format!("v{}", i / 2))));
            r.attrs
                .push(("a_b".to_string(), AttrValue::Bool(i / 2 == 3)));
            r
        })
        .collect()
}

fn blocks_of_two(name: &str, form: Form, base: i64) -> Object {
    Object {
        name: name.to_string(),
        form,
        records: rows_from(base),
        cfg: two_a_block(),
    }
}

/// RLOG 6 listing [`pairs`], with `s` and the attribute `a_s` in POSTINGS when
/// `postings`.
fn listing(postings: bool) -> Form {
    Form::Indexed {
        six: true,
        columns: pairs()
            .into_iter()
            .map(|(path, ty)| BodyPathColumn {
                path,
                ty,
                postings: postings && ty == BodyPathType::Str,
                key_index: false,
            })
            .collect(),
        postings: if postings {
            vec!["a_s".to_string()]
        } else {
            Vec::new()
        },
        key_index: Vec::new(),
    }
}

/// [`declared`] and the same values as declared attributes.
fn both_sources() -> Vec<DeclaredColumn> {
    let mut out = declared();
    out.push(DeclaredColumn::new("a_n", DeclaredType::I64));
    out.push(DeclaredColumn::new("a_s", DeclaredType::Str));
    out.push(DeclaredColumn::new("a_b", DeclaredType::Bool));
    out
}

fn on_body(predicate: &str) -> String {
    predicate
        .replace("{n}", "num")
        .replace("{s}", "s")
        .replace("{b}", "flag")
}

fn on_attributes(predicate: &str) -> String {
    predicate
        .replace("{n}", "a_n")
        .replace("{s}", "a_s")
        .replace("{b}", "a_b")
}

/// One predicate over `{n}`, `{s}` and `{b}`.
struct Case {
    predicate: &'static str,
    /// The rows of [`body`] it keeps.
    rows: Vec<i64>,
    /// The blocks a listing object with `s` in POSTINGS decodes for it.
    blocks: u64,
}

fn cases() -> Vec<Case> {
    let case = |predicate, rows: &[i64], blocks| Case {
        predicate,
        rows: rows.to_vec(),
        blocks,
    };
    // Block 7 has no value of `n`, so no bounds, and no arm on `n` drops it
    // unless the bounds of the whole object do.
    vec![
        case("{n} = 5", &[5], 2),
        case("5 = {n}", &[5], 2),
        case("{n} < 3", &[0, 1, 2], 3),
        case("{n} <= 1", &[0, 1], 2),
        case("{n} > 11", &[12, 13], 2),
        case("{n} >= 10", &[10, 11, 12, 13], 3),
        case("{n} BETWEEN 4 AND 7", &[4, 5, 6, 7], 3),
        case("{n} > 3 AND {n} < 6", &[4, 5], 2),
        // One range over the list, so the blocks between are kept.
        case("{n} IN (1, 6)", &[1, 6], 5),
        case("{n} = 1 OR {n} = 6", &[1, 6], 5),
        // Block 5 holds no value but 10.
        case("{n} <> 10", &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 13], 7),
        case("NOT ({n} = 10)", &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 13], 7),
        case("{n} = 99", &[], 0),
        case("{b} >= true", &[6, 7], 1),
        case("{b} < true AND {n} < 2", &[0, 1], 2),
        case("{s} = 'v2'", &[4, 5], 1),
        case("{s} = 'absent'", &[], 0),
        case("{s} = 'v2' AND {n} = 5", &[5], 1),
        case("{s} = 'v2' AND {n} = 9", &[], 0),
        // No arm on either source. DataFusion rewrites `b = true` to `b` and
        // `b = false` to `NOT b` before the pushdown.
        case("{b} = true", &[6, 7], 8),
        case("{b} = false AND {n} < 2", &[0, 1], 2),
        case("{b} BETWEEN true AND true", &[6, 7], 8),
        case("{b} <> false", &[6, 7], 8),
        case("{b} IN (true)", &[6, 7], 8),
        case("{s} IN ('v2', 'v3')", &[4, 5, 6, 7], 8),
        case(
            "{s} <> 'v2' AND {s} <> 'v3'",
            &[0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15],
            8,
        ),
        case("{s} LIKE '%2%'", &[4, 5], 8),
        case("{s} > 'v5'", &[12, 13, 14, 15], 8),
        case("{n} IS NULL", &[14, 15], 8),
        case("{n} IS NOT NULL AND {b}", &[6, 7], 8),
        case("coalesce({n}, 5) = 5", &[5, 14, 15], 8),
        case("{n} = 5 OR severity_num = 200", &[5], 8),
        case("{n} = 5 OR {n} IS NULL", &[5, 14, 15], 8),
    ]
}

fn bodies(rows: &[i64]) -> Vec<Row> {
    rows.iter().map(|i| vec![Some(body(*i))]).collect()
}

/// `(blocks in the objects read, blocks decoded)`.
fn blocks(stats: &SqlStats) -> (u64, u64) {
    (stats.blocks_total, stats.blocks_scanned)
}

/// Two objects of the same rows, one listing the paths and one not. Every
/// shape drops its exact blocks of the first, as the same predicate over an
/// attribute of the same values does, and none of the second, and both return
/// the same rows. No arm drops an object.
#[tokio::test]
async fn predicate_on_a_body_column_prunes_blocks_on_the_column_route_only() {
    let listed = || blocks_of_two("listed", listing(true), 0);
    let listed = (listed(), publish_all(&[listed()], both_sources()).await);
    let mut unlisted = Vec::new();
    for form in [Form::V5, Form::V6(Vec::new())] {
        let object = blocks_of_two("unlisted", form, 0);
        unlisted.push(publish_all(&[object], both_sources()).await);
    }
    let second = blocks_of_two("unlisted", Form::V6(Vec::new()), 100);
    let together = publish_all(&[listed.0, second], both_sources()).await;
    let listed = listed.1;

    for case in cases() {
        let sql =
            |predicate: String| format!("SELECT body FROM logs WHERE {predicate} ORDER BY ts");
        let body_sql = sql(on_body(case.predicate));
        let want = bodies(&case.rows);

        let (rows, stats) = listed.run(&body_sql).await;
        assert_eq!(rows, want, "listed: {body_sql}");
        assert_eq!(blocks(&stats), (BLOCKS, case.blocks), "listed: {body_sql}");
        assert_eq!(stats.segments_pruned_by_stats, 0, "{body_sql}");
        assert_eq!(
            stats.body_path_fallback,
            BodyPathFallbackStats::default(),
            "{body_sql}"
        );

        let attr_sql = sql(on_attributes(case.predicate));
        let (rows, stats) = listed.run(&attr_sql).await;
        assert_eq!(rows, want, "attribute: {attr_sql}");
        assert_eq!(
            blocks(&stats),
            (BLOCKS, case.blocks),
            "attribute: {attr_sql}"
        );

        for fx in &unlisted {
            let (rows, stats) = fx.run(&body_sql).await;
            assert_eq!(rows, want, "unlisted: {body_sql}");
            assert_eq!(blocks(&stats), (BLOCKS, BLOCKS), "unlisted: {body_sql}");
            assert_eq!(stats.segments_pruned_by_stats, 0, "{body_sql}");
            assert_eq!(stats.body_path_fallback.rows, ROWS as u64, "{body_sql}");
        }

        let (rows, stats) = together.run(&body_sql).await;
        let twice = [want.clone(), want].concat();
        assert_eq!(rows, twice, "together: {body_sql}");
        assert_eq!(
            blocks(&stats),
            (2 * BLOCKS, BLOCKS + case.blocks),
            "together: {body_sql}"
        );
        assert_eq!(stats.segments_pruned_by_stats, 0, "{body_sql}");
        assert_eq!(stats.body_path_fallback.objects, 1, "{body_sql}");
    }
}

/// An object that lists the path at another type only is read whole: its
/// values of that type say nothing about the declared one.
#[tokio::test]
async fn a_path_listed_at_another_type_prunes_nothing() {
    let other = Form::Indexed {
        six: true,
        columns: [
            (path(&["n"]), BodyPathType::Str),
            (path(&["s"]), BodyPathType::I64),
            (path(&["o", "b"]), BodyPathType::I64),
        ]
        .map(|(path, ty)| BodyPathColumn {
            path,
            ty,
            postings: true,
            key_index: false,
        })
        .to_vec(),
        postings: Vec::new(),
        key_index: Vec::new(),
    };
    // Every `s` an integer, so that column has a page and terms in each block.
    let mut object = blocks_of_two("other", other, 0);
    let digits = |s: &str| {
        s.replace(r#""s":"v"#, r#""s":"#)
            .replace(r#"","o""#, r#","o""#)
    };
    let fx = publish_all(&[object.clone()], declared()).await;
    for case in cases() {
        let sql = format!(
            "SELECT body FROM logs WHERE {} ORDER BY ts",
            on_body(case.predicate)
        );
        let (rows, stats) = fx.run(&sql).await;
        assert_eq!(rows, bodies(&case.rows), "{sql}");
        assert_eq!(blocks(&stats), (BLOCKS, BLOCKS), "{sql}");
    }
    for r in &mut object.records[..14] {
        r.body = digits(&r.body);
    }
    let fx = publish_all(&[object], declared()).await;
    let sql = "SELECT body FROM logs WHERE s = 'v7' ORDER BY ts";
    let (rows, stats) = fx.run(sql).await;
    assert_eq!(rows, bodies(&[14, 15]), "{sql}");
    assert_eq!(blocks(&stats), (BLOCKS, BLOCKS), "{sql}");

    // The path at both types: each column prunes on its own. Block 7 alone has
    // the string, and no other block is read for it.
    let both = Form::Indexed {
        six: true,
        columns: [BodyPathType::I64, BodyPathType::Str]
            .map(|ty| BodyPathColumn {
                path: path(&["n"]),
                ty,
                postings: ty == BodyPathType::Str,
                key_index: false,
            })
            .to_vec(),
        postings: Vec::new(),
        key_index: Vec::new(),
    };
    let declared = vec![
        DeclaredColumn::from_body_path("n_i", path(&["n"]), BodyPathType::I64),
        DeclaredColumn::from_body_path("n_s", path(&["n"]), BodyPathType::Str),
    ];
    let fx = publish_all(&[blocks_of_two("both", both, 0)], declared).await;
    for (predicate, rows, scanned) in [
        ("n_i = 5", vec![5], 2),
        ("n_s = 'none'", vec![14, 15], 1),
        // A number is no string of its digits.
        ("n_s = '5'", vec![], 0),
    ] {
        let sql = format!("SELECT body FROM logs WHERE {predicate} ORDER BY ts");
        let (got, stats) = fx.run(&sql).await;
        assert_eq!(got, bodies(&rows), "{sql}");
        assert_eq!(blocks(&stats), (BLOCKS, scanned), "{sql}");
    }
}

/// An equality on an indexed string path drops the blocks POSTINGS excludes;
/// on a path that is not indexed nothing excludes a block.
#[tokio::test]
async fn postings_prune_an_indexed_str_path_only() {
    for (indexed, scanned, by_postings) in [(true, 1, 7), (false, BLOCKS, 0)] {
        let fx = publish_all(&[blocks_of_two("o", listing(indexed), 0)], both_sources()).await;
        for column in ["s", "a_s"] {
            let sql = format!("SELECT body FROM logs WHERE {column} = 'v2' ORDER BY ts");
            let (rows, stats) = fx.run(&sql).await;
            assert_eq!(rows, bodies(&[4, 5]), "{indexed}: {sql}");
            assert_eq!(blocks(&stats), (BLOCKS, scanned), "{indexed}: {sql}");
            assert_eq!(
                stats.blocks_pruned_by_postings, by_postings,
                "{indexed}: {sql}"
            );
        }
    }
}

/// The plan shows a pushed arm of a body column in the count an attribute's
/// arm is in, and adds its path and type. The filter stays above the scan.
#[tokio::test]
async fn the_plan_names_the_path_of_a_pushed_body_arm() {
    let table = table(&[blocks_of_two("logs/o.rlog", listing(true), 0)]).await;
    for (predicate, arms) in [
        ("num = 5", r#"["n"] i64"#),
        ("num <> 5", r#"["n"] i64"#),
        ("flag = false AND s = 'v2'", r#"["s"] str"#),
        ("num IN (1, 6)", r#"["n"] i64"#),
        ("num > 3 AND s = 'v2'", r#"["n"] i64, ["s"] str"#),
        ("flag >= true", r#"["o", "b"] bool"#),
    ] {
        let sql = format!("SELECT ts FROM logs WHERE {predicate}");
        let text = table.run(&sql).await.text();
        let count = arms.matches('[').count();
        assert!(
            text.contains(&format!("content=0, prune={count}, ")),
            "{sql}\n{text}"
        );
        assert!(
            text.contains(&format!(", body_path_prune=[{arms}]")),
            "{sql}\n{text}"
        );
        assert!(text.contains("FilterExec"), "{sql}\n{text}");
        assert!(!text.contains("row_filters"), "{sql}\n{text}");
    }
    let attribute = table
        .run_with(both_sources(), "SELECT ts FROM logs WHERE a_n = 5")
        .await
        .text();
    assert!(attribute.contains("content=0, prune=1, "), "{attribute}");
    assert!(!attribute.contains("body_path_prune"), "{attribute}");
}

// --- attributes of the column's names ----------------------------------------

/// The one value every poisoned attribute has: no predicate of
/// [`poisoned_predicates`] keeps a block of them.
const POISON: i64 = -5;

/// The names an attribute could be mistaken for the body column `name` by: the
/// SQL name, the name the path's column has in FIELD_DIR, and the reserved name
/// it has outside FIELD_DIR.
fn names(name: &str) -> [String; 3] {
    let keys: &[&str] = match name {
        "num" => &["n"],
        "s" => &["s"],
        _ => &["o", "b"],
    };
    let encoded = encode_body_path(keys);
    let reserved = format!("{BODY_COLUMN_PREFIX}{encoded}");
    [name.to_string(), encoded, reserved]
}

/// [`rows_from`] with attributes of the [`names`] of each column, whose values
/// exclude every block.
fn poisoned(name: &str, form: Form) -> Object {
    let mut object = blocks_of_two(name, form, 0);
    for r in &mut object.records {
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str("api".to_string()),
        )];
        r.stream_id = log_stream_id(&resource, "scope", "1.0", &[]);
        r.stream_attrs = stream_attrs_bytes(&resource, "scope", "1.0", &[]);
        r.attrs.clear();
        for (column, value) in [
            ("num", AttrValue::I64(POISON)),
            ("s", AttrValue::Str("poison".to_string())),
            ("flag", AttrValue::Bool(false)),
        ] {
            for name in names(column) {
                r.attrs.push((name, value.clone()));
            }
        }
    }
    object
}

/// `(predicate over the body, rows)`; the poisoned attribute excludes every
/// block for each.
fn poisoned_predicates() -> Vec<(&'static str, Vec<i64>)> {
    vec![
        ("num = 5", vec![5]),
        ("num > 11", vec![12, 13]),
        ("num IN (1, 6)", vec![1, 6]),
        ("num BETWEEN 4 AND 5", vec![4, 5]),
        ("num <> -5", (0..14).collect()),
        ("s = 'v2'", vec![4, 5]),
        ("flag >= true", vec![6, 7]),
    ]
}

/// Both versions listing no path, with every poisoned attribute in POSTINGS
/// and KEY_IDX.
fn poisoned_forms() -> Vec<Form> {
    let keyed = |column: &str, ty: KeyType| names(column).map(|name| (name, ty));
    [false, true]
        .map(|six| Form::Indexed {
            six,
            columns: Vec::new(),
            postings: names("s").to_vec(),
            key_index: [keyed("num", KeyType::I64), keyed("s", KeyType::Str)].concat(),
        })
        .to_vec()
}

/// An attribute of the column's SQL name, or of the reserved encoded name of
/// its path, answers for no body column: nothing is pruned on it and every row
/// comes back. The attribute's own predicate prunes every block.
#[tokio::test]
async fn an_attribute_of_either_name_prunes_nothing() {
    for form in poisoned_forms() {
        let object = || poisoned("o", form.clone());
        let fx = publish_all(&[object()], declared()).await;
        for (predicate, rows) in poisoned_predicates() {
            let sql = format!("SELECT body FROM logs WHERE {predicate} ORDER BY ts");
            let (got, stats) = fx.run(&sql).await;
            assert_eq!(got, bodies(&rows), "{form:?}: {sql}");
            assert_eq!(blocks(&stats), (BLOCKS, BLOCKS), "{form:?}: {sql}");
            assert_eq!(stats.segments_pruned_by_stats, 0, "{form:?}: {sql}");
            assert_eq!(stats.segments_pruned_by_key_index, 0, "{form:?}: {sql}");
            assert_eq!(stats.blocks_pruned_by_key_index, 0, "{form:?}: {sql}");
        }

        // Without the statistics, which would drop the object unopened.
        let mut control = table(&[object()]).await;
        control.segments[0].declared_column_stats = DeclaredColumnStats::default();
        control.cstat = Arc::new(LoadedColumnStats::from_maps(HashMap::new(), HashMap::new()));
        // Above the bound an equality on a key-indexed field probes KEY_IDX,
        // which proves the attribute's absent key and is not asked for the body
        // column's.
        control.partitions = Some(1);
        for (sql, rows) in [
            ("SELECT body FROM logs WHERE num = 5", vec![5]),
            (
                "SELECT body FROM logs WHERE s = 'v2' ORDER BY ts",
                vec![4, 5],
            ),
        ] {
            let ran = control.run(sql).await;
            assert_eq!(ran.rows, bodies(&rows), "{form:?}: {sql}");
            assert_eq!(ran.sum("segments_pruned_by_key_index"), 0, "{sql}");
            assert_eq!(ran.sum("blocks_scanned"), BLOCKS as usize, "{sql}");
            let attributes = vec![
                DeclaredColumn::new("num", DeclaredType::I64),
                DeclaredColumn::new("s", DeclaredType::Str),
            ];
            let ran = control.run_with(attributes, sql).await;
            assert_eq!(ran.sum("segments_pruned_by_key_index"), 1, "{sql}");
        }
        control.partitions = None;
        for pick in 0..3 {
            let name = |column: &str| names(column)[pick].clone();
            let attributes = vec![
                DeclaredColumn::new(name("num"), DeclaredType::I64),
                DeclaredColumn::new(name("s"), DeclaredType::Str),
                DeclaredColumn::new(name("flag"), DeclaredType::Bool),
            ];
            for (predicate, _) in poisoned_predicates() {
                let column = predicate.split(' ').next().expect("a column");
                let sql = format!(
                    "SELECT body FROM logs WHERE \"{}\"{}",
                    name(column),
                    predicate.strip_prefix(column).expect("the rest")
                );
                let ran = control.run_with(attributes.clone(), &sql).await;
                assert_eq!(ran.rows, expect(&[]), "{form:?}: {sql}");
                assert_eq!(ran.sum("blocks_total"), BLOCKS as usize, "{sql}");
                assert_eq!(ran.sum("blocks_scanned"), 0, "{form:?}: {sql}");
            }
        }
    }
}

/// Stamps and `.cstat` entries under the [`names`] of each column, all exact for
/// the attribute and excluding every predicate, drop no object and answer no
/// aggregate over the body column. Under the attribute they do both.
#[tokio::test]
async fn stamps_and_statistics_of_either_name_are_unused() {
    for form in poisoned_forms().into_iter().chain([listing(true)]) {
        let listed = matches!(&form, Form::Indexed { columns, .. } if !columns.is_empty());
        let mut table = table(&[poisoned("logs/o.rlog", form)]).await;
        let stamp = |name: &String, ty, value: DeclaredStatValue| {
            DeclaredColumnStat::new(name, ty, Some(value), Some(value), 0).expect("stamp")
        };
        let i64_stamp = |name| stamp(name, DeclaredStatType::I64, DeclaredStatValue::I64(POISON));
        let bool_stamp = |name| stamp(name, DeclaredStatType::Bool, DeclaredStatValue::Bool(false));
        let record = ravel_proto::commit::v1::CommitRecord {
            sample_count: ROWS as u64,
            declared_column_stats: [
                names("num").each_ref().map(i64_stamp),
                names("flag").each_ref().map(bool_stamp),
            ]
            .concat()
            .iter()
            .map(encode_stamp)
            .collect(),
            ..Default::default()
        };
        let stamps = ravel_commit::declared_stats::read_commit_record(&record);
        let seg = &mut table.segments[0];
        seg.declared_column_stats = DeclaredColumnStats::from_validated(&stamps);
        let value = || {
            Some(ColumnValue {
                kind: Some(Kind::I64(POISON)),
            })
        };
        let columns = names("num")
            .map(|name| ColumnStat {
                name,
                declared_type: 2, // ravel.sys.v1.TypedAttrColumnType::I64
                non_null_count: ROWS as u64,
                null_count: 0,
                min: value(),
                max: value(),
                dictionary_present: false,
                dictionary: Vec::new(),
                sum: None,
            })
            .to_vec();
        let entry = ColumnStatsSegment {
            ingest_hour_bucket: 0,
            shard: 0,
            writer_id: seg.writer_id.as_bytes().to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns,
        };
        table.cstat = Arc::new(LoadedColumnStats::from_maps(
            HashMap::from([((0, 0, *seg.writer_id.as_bytes(), 1, 1), entry)]),
            HashMap::new(),
        ));

        for (predicate, rows) in poisoned_predicates() {
            let sql = format!("SELECT body FROM logs WHERE {predicate} ORDER BY ts");
            let ran = table.run(&sql).await;
            assert_eq!(ran.rows, bodies(&rows), "{sql}\n{}", ran.text());
            assert_eq!(ran.sum("segments_opened"), 1, "{sql}\n{}", ran.text());
            assert_eq!(ran.sum("segments_pruned_by_stats"), 0, "{sql}");
            if !listed {
                assert_eq!(ran.sum("blocks_scanned"), BLOCKS as usize, "{sql}");
            }
        }
        // 0 + 1 + ... + 13, with 10 in place of 11.
        for (sql, want) in [
            (
                "SELECT min(num), max(num), count(num) FROM logs",
                &["0", "13", "14"][..],
            ),
            ("SELECT count(*) FROM logs WHERE num <> -5", &["14"]),
            ("SELECT sum(num) FROM logs", &["90"]),
            ("SELECT min(flag), max(flag) FROM logs", &["false", "true"]),
        ] {
            let ran = table.run(sql).await;
            assert_eq!(ran.rows, expect(&[want]), "{sql}\n{}", ran.text());
            assert!(ran.text().contains("LogsScanExec"), "{sql}\n{}", ran.text());
            assert_eq!(ran.sum("segments_answered_from_stamp"), 0, "{sql}");
            assert_eq!(ran.sum("segments_answered_from_cstat"), 0, "{sql}");
        }

        for name in names("num") {
            let attribute = vec![DeclaredColumn::new(name.clone(), DeclaredType::I64)];
            let ran = table
                .run_with(
                    attribute.clone(),
                    &format!("SELECT body FROM logs WHERE \"{name}\" = 5"),
                )
                .await;
            assert_eq!(ran.sum("segments_pruned_by_stats"), 1, "{}", ran.text());
            assert_eq!(ran.sum("segments_opened"), 0, "{}", ran.text());
            let ran = table
                .run_with(
                    attribute,
                    &format!("SELECT min(\"{name}\"), max(\"{name}\") FROM logs"),
                )
                .await;
            assert_eq!(ran.rows, expect(&[&["-5", "-5"]]));
            assert!(!ran.text().contains("LogsScanExec"), "{}", ran.text());
        }
    }
}

/// A KEY_IDX field of the body path itself, which a writer may index, serves
/// no equality on the column: the probe is not asked.
#[tokio::test]
async fn a_key_indexed_body_path_is_not_probed() {
    let columns = pairs()
        .into_iter()
        .map(|(path, ty)| BodyPathColumn {
            path,
            ty,
            postings: false,
            key_index: ty != BodyPathType::Bool,
        })
        .collect();
    let form = Form::Indexed {
        six: true,
        columns,
        postings: Vec::new(),
        key_index: Vec::new(),
    };
    let mut table = table(&[blocks_of_two("logs/o.rlog", form, 0)]).await;
    // Above the bound, where an equality with a key does probe.
    table.partitions = Some(1);
    for (predicate, rows, scanned) in [
        ("num = 5", vec![5], 2),
        ("num = 99", vec![], 0),
        ("s = 'v2'", vec![4, 5], BLOCKS),
        ("s = 'absent'", vec![], BLOCKS),
    ] {
        let sql = format!("SELECT body FROM logs WHERE {predicate} ORDER BY ts");
        let ran = table.run(&sql).await;
        assert_eq!(ran.rows, bodies(&rows), "{sql}");
        assert_eq!(ran.sum("blocks_scanned") as u64, scanned, "{sql}");
        assert_eq!(ran.sum("segments_pruned_by_key_index"), 0, "{sql}");
        assert_eq!(ran.sum("blocks_pruned_by_key_index"), 0, "{sql}");
    }
}

// --- ES|QL ---------------------------------------------------------------------

/// ES|QL reaches the same scan, so the same predicate drops the same blocks.
#[tokio::test]
async fn esql_predicate_on_a_body_column_prunes_on_the_column_route_only() {
    for (form, pruned) in [(listing(true), true), (Form::V5, false)] {
        let fx = publish_all(&[blocks_of_two("o", form, 0)], declared()).await;
        for (predicate, rows, scanned) in [
            ("num == 5", vec![5], 2),
            ("num >= 10 AND num < 12", vec![10, 11], 2),
            ("s == \"v2\"", vec![4, 5], 1),
            (
                "num != 10",
                (0..14).filter(|i| n_of(*i) != Some(10)).collect(),
                7,
            ),
        ] {
            let text = format!("FROM logs | WHERE {predicate} | SORT num | KEEP body");
            let prepared = esql::prepare(
                &text,
                &ravel_esql::Limits::default(),
                &PrepareContext {
                    declared: declared(),
                    now_ns: 1_000_000,
                    start: Some(0),
                    end: Some(1_000_000),
                },
            )
            .expect("prepares");
            let outcome = esql::execute(
                &fx.executor,
                tenant().hash(),
                &prepared,
                &esql_request(),
                &LiveAccounting::new(),
            )
            .await
            .expect("runs");
            let EsqlRun::Catalog(run) = &outcome.run else {
                panic!("{text}: not run");
            };
            let stats = &run.stats;
            let mut got = rows_of(outcome.output().batches());
            let mut want = bodies(&rows);
            got.sort();
            want.sort();
            assert_eq!(got, want, "{text}");
            let want = if pruned { scanned } else { BLOCKS };
            assert_eq!(blocks(stats), (BLOCKS, want), "{text}");
        }
    }
}

// --- an object merged from both kinds ------------------------------------------

const HOUR_NS: i64 = 3_600_000_000_000;

/// Activates RLOG 6 in `store` and compacts its only bucket.
async fn compact(store: &Arc<dyn ObjectStoreBackend>) {
    #[derive(Debug)]
    struct Still;
    impl CompatClock for Still {
        fn now_unix_ns(&self) -> i64 {
            HOUR_NS
        }
    }
    let keys = || CompatKeys::from_file_keys(&[[7; 32]]).expect("a key");
    let family = |name: &str, version: u32| CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    let record = CompatRecord {
        format_version: COMPAT_FORMAT_VERSION,
        baseline_release_major: 0,
        baseline_release_minor: 34,
        families: vec![
            family(FAMILY_RLOG, u32::from(VERSION)),
            family(FAMILY_COMPACTION_RECORD, 1),
        ],
        max_publish_lifetime_ns: HOUR_NS,
        ..Default::default()
    };
    create_compat(store.as_ref(), &keys(), record)
        .await
        .expect("sys/compat");
    let tenant = tenant().hash();
    validate_or_adopt(
        store.as_ref(),
        &tenant,
        Signal::Logs,
        1,
        1,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    for (name, version) in [
        (FAMILY_RLOG, u32::from(VERSION_6)),
        (FAMILY_COMPACTION_RECORD, 2),
    ] {
        activate_family(store.as_ref(), &keys(), name, version, "test", HOUR_NS)
            .await
            .expect("activate");
    }
    let view = CompatView::new(Arc::clone(store), keys(), Arc::new(Still));
    view.refresh().await.expect("refresh");
    let config = CompactorConfig {
        compat_policy: Some(MaintainCompatPolicy::new(view, Arc::new(Still))),
        reencode_writer_enabled: true,
        ..CompactorConfig::default()
    };
    let outcome = compact_bucket(
        store.as_ref(),
        &FixedClock::new(24 * HOUR_NS),
        &config,
        &Bucket::new(tenant, Signal::Logs, 0, 0),
    )
    .await
    .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
}

/// Compaction of an input that lists the path and one that does not writes one
/// object that lists it, with the values of both, and the predicate prunes
/// that object on the values of either.
#[tokio::test]
async fn a_merged_object_prunes_on_backfilled_values() {
    const EACH: i64 = 10_000;
    let input = |name: &str, form: Form, base: i64| Object {
        name: name.to_string(),
        form,
        records: (base..base + EACH)
            .map(|i| rec(i, &format!(r#"{{"n":{i}}}"#)))
            .collect(),
        cfg: RlogConfig::default(),
    };
    let listed = Form::V6(vec![(path(&["n"]), BodyPathType::I64)]);
    let objects = [
        input("listed", listed, 0),
        input("unlisted", Form::V6(Vec::new()), EACH),
    ];
    let num = || {
        vec![DeclaredColumn::from_body_path(
            "num",
            path(&["n"]),
            BodyPathType::I64,
        )]
    };
    let before = publish_all(&objects, num()).await;
    // 8,192 rows a block: two blocks in each input, three in the merged object.
    let figures = |stats: &SqlStats| (blocks(stats), stats.body_path_fallback.rows);
    let count = "SELECT count(*), min(ts), max(num) FROM logs WHERE num";
    let statements = [
        (format!("{count} = 100"), ((4, 3), 10_000), (3, 1)),
        (format!("{count} = 19000"), ((4, 2), 10_000), (3, 1)),
        (
            format!("{count} BETWEEN 9000 AND 11000"),
            ((4, 3), 10_000),
            (3, 1),
        ),
        (format!("{count} < 0"), ((4, 2), 10_000), (3, 0)),
    ];
    let mut answers = Vec::new();
    for (sql, want, _) in &statements {
        let (rows, stats) = before.run(sql).await;
        assert_eq!(figures(&stats), *want, "{sql}");
        answers.push(rows);
    }
    assert_eq!(answers[2][0][0].as_deref(), Some("2001"));

    compact(&before.store).await;
    let after = over(
        Arc::clone(&before.store),
        Vec::new(),
        num(),
        SqlConfig::default(),
    );
    for ((sql, _, want), answer) in statements.iter().zip(&answers) {
        let (rows, stats) = after.run(sql).await;
        assert_eq!(&rows, answer, "{sql}");
        assert_eq!(stats.segments, 1, "{sql}: the merged object alone");
        assert_eq!(figures(&stats), (*want, 0), "{sql}");
    }
}

// --- the property ----------------------------------------------------------------

/// Values one path takes: integers at both ends of the `i64` range and past
/// them, strings that are empty, hold JSON or exceed 64 bytes, and values of no
/// declared type.
const TOKENS: &[&str] = &[
    "0",
    "3",
    "4",
    "-7",
    "9223372036854775807",
    "9223372036854775806",
    "-9223372036854775808",
    "9223372036854775808",
    "4.0",
    r#""""#,
    r#""a""#,
    r#""4""#,
    r#""true""#,
    r#""{\"n\":4}""#,
    r#""{\"n\": 4}""#,
    r#""0123456789012345678901234567890123456789012345678901234567890123456789x""#,
    r#""0123456789012345678901234567890123456789012345678901234567890123456789y""#,
    "true",
    "false",
    "null",
    "[4]",
    r#"{"n":4}"#,
];

const INTS: &[i64] = &[i64::MIN, -7, 0, 3, 4, 5, i64::MAX - 1, i64::MAX];

const STRINGS: &[&str] = &[
    "",
    "a",
    "4",
    "absent",
    r#"{"n":4}"#,
    "0123456789012345678901234567890123456789012345678901234567890123456789x",
    "0123456789012345678901234567890123456789012345678901234567890123456789z",
];

/// A body over `n` and `o.n`, each of which may be missing or repeat, or one
/// that is no JSON object.
fn arb_pruned_body() -> impl Strategy<Value = String> {
    let token = || prop::sample::select(TOKENS);
    let member = prop_oneof![
        3 => token().prop_map(|v| format!(r#""n":{v}"#)),
        2 => token().prop_map(|v| format!(r#""o":{{"n":{v}}}"#)),
        1 => (token(), token()).prop_map(|(a, b)| format!(r#""o":{{"n":{a},"n":{b}}}"#)),
    ];
    prop_oneof![
        8 => prop::collection::vec(member, 0..4).prop_map(|m| format!("{{{}}}", m.join(","))),
        1 => prop::sample::select(OTHER_BODIES).prop_map(str::to_string),
    ]
}

/// One comparison on column `.0` of [`pruned_columns`].
#[derive(Clone, Debug)]
enum Test {
    Compare(&'static str, usize),
    Between(usize, usize),
    In(Vec<usize>),
}

fn arb_test() -> impl Strategy<Value = (usize, Test)> {
    let op = prop::sample::select(&["=", "<>", "<", "<=", ">", ">="][..]);
    let test = prop_oneof![
        5 => (op, 0..8usize).prop_map(|(op, v)| Test::Compare(op, v)),
        1 => (0..8usize, 0..8usize).prop_map(|(a, b)| Test::Between(a, b)),
        1 => prop::collection::vec(0..8usize, 1..4).prop_map(Test::In),
    ];
    (0..6usize, test)
}

/// Both paths at every type.
fn pruned_columns() -> Vec<(&'static str, Vec<String>, BodyPathType)> {
    use BodyPathType::{Bool, I64, Str};
    vec![
        ("n_i", path(&["n"]), I64),
        ("n_s", path(&["n"]), Str),
        ("n_b", path(&["n"]), Bool),
        ("o_i", path(&["o", "n"]), I64),
        ("o_s", path(&["o", "n"]), Str),
        ("o_b", path(&["o", "n"]), Bool),
    ]
}

/// Literal `pick` of type `ty`, as SQL.
fn literal(ty: BodyPathType, pick: usize) -> String {
    match ty {
        BodyPathType::I64 => format!("CAST('{}' AS BIGINT)", INTS[pick % INTS.len()]),
        BodyPathType::Str => format!("'{}'", STRINGS[pick % STRINGS.len()]),
        BodyPathType::Bool => (pick.is_multiple_of(2)).to_string(),
    }
}

/// How the value of `body` at `path` compares with literal `pick`, `None` for
/// a null.
fn compared(
    body: &str,
    path: &[String],
    ty: BodyPathType,
    pick: usize,
) -> Option<std::cmp::Ordering> {
    Some(match body_path_value(body, path, ty)? {
        BodyPathValue::I64(v) => v.cmp(&INTS[pick % INTS.len()]),
        BodyPathValue::Str(v) => v.as_bytes().cmp(STRINGS[pick % STRINGS.len()].as_bytes()),
        BodyPathValue::Bool(v) => v.cmp(&(pick.is_multiple_of(2))),
    })
}

/// The predicate `tests` joined by `AND`, as SQL.
fn sql_of(tests: &[(usize, Test)]) -> String {
    let columns = pruned_columns();
    let one = |(column, test): &(usize, Test)| {
        let (name, _, ty) = &columns[*column];
        let lit = |pick: &usize| literal(*ty, *pick);
        match test {
            Test::Compare(op, v) => format!("{name} {op} {}", lit(v)),
            Test::Between(a, b) => format!("{name} BETWEEN {} AND {}", lit(a), lit(b)),
            Test::In(list) => {
                let list: Vec<String> = list.iter().map(lit).collect();
                format!("{name} IN ({})", list.join(", "))
            }
        }
    };
    tests.iter().map(one).collect::<Vec<_>>().join(" AND ")
}

/// Whether the extraction rules and SQL's comparison keep `body`: a null keeps
/// no row.
fn keeps(tests: &[(usize, Test)], body: &str) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let columns = pruned_columns();
    tests.iter().all(|(column, test)| {
        let (_, path, ty) = &columns[*column];
        let to = |pick: &usize| compared(body, path, *ty, *pick);
        match test {
            Test::Compare(op, v) => to(v).is_some_and(|o| match *op {
                "=" => o == Equal,
                "<>" => o != Equal,
                "<" => o == Less,
                "<=" => o != Greater,
                ">" => o == Greater,
                _ => o != Less,
            }),
            Test::Between(a, b) => {
                to(a).is_some_and(|o| o != Less) && to(b).is_some_and(|o| o != Greater)
            }
            Test::In(list) => list.iter().any(|v| to(v) == Some(Equal)),
        }
    })
}

/// Generated bodies and predicates, over objects that list every column, some
/// or none: the answer with pruning, the answer with the predicate kept from
/// the reader, and the rows the extraction rules keep are the same. Attributes
/// of every name a column has hold a value of their own.
#[test]
fn pruned_answers_match_unpruned_answers_and_the_extraction_rules() {
    let pruned = Cell::new(0usize);
    let unpruned = Cell::new(0usize);
    let config = ProptestConfig::with_cases(64);
    proptest!(config, |(
        input in prop::collection::vec(arb_pruned_body(), 6..24),
        forms in prop::collection::vec(0..5usize, 3),
        tests in prop::collection::vec(prop::collection::vec(arb_test(), 1..3), 6),
    )| {
        let columns = pruned_columns();
        let all: Vec<BodyPathColumn> = columns
            .iter()
            .map(|(_, path, ty)| BodyPathColumn {
                path: path.clone(),
                ty: *ty,
                postings: *ty == BodyPathType::Str,
                key_index: false,
            })
            .collect();
        let six = |columns: Vec<BodyPathColumn>| Form::Indexed {
            six: true,
            columns,
            postings: Vec::new(),
            key_index: Vec::new(),
        };
        let form = |pick: usize| match pick {
            0 => Form::V5,
            1 => Form::V6(Vec::new()),
            // Each path at one type alone.
            2 => six(vec![all[1].clone(), all[3].clone()]),
            _ => six(all.clone()),
        };
        let third = input.len().div_ceil(3);
        let objects: Vec<Object> = input
            .chunks(third)
            .zip(&forms)
            .enumerate()
            .map(|(o, (chunk, pick))| Object {
                name: format!("logs/{o}.rlog"),
                form: form(*pick),
                records: chunk
                    .iter()
                    .enumerate()
                    .map(|(i, body)| {
                        let mut r = rec((o * third + i) as i64 + 1, body);
                        for (name, path, ty) in &columns {
                            let value = match ty {
                                BodyPathType::I64 => AttrValue::I64(1_234),
                                BodyPathType::Str => AttrValue::Str("attribute".to_string()),
                                BodyPathType::Bool => AttrValue::Bool(true),
                            };
                            r.attrs.push((name.to_string(), value));
                            if *ty == BodyPathType::I64 {
                                let encoded = encode_body_path(path);
                                let reserved = format!("{BODY_COLUMN_PREFIX}{encoded}");
                                r.attrs.push((encoded, AttrValue::I64(1_234)));
                                r.attrs.push((reserved, AttrValue::I64(1_234)));
                            }
                        }
                        r
                    })
                    .collect(),
                cfg: two_a_block(),
            })
            .collect();
        let declared: Vec<DeclaredColumn> = columns
            .iter()
            .map(|(name, p, t)| DeclaredColumn::from_body_path(*name, p.clone(), *t))
            .collect();
        let failed = block_on(async {
            let table = table(&objects).await;
            for tests in &tests {
                let predicate = sql_of(tests);
                let select = |p: &str| format!("SELECT ts, body FROM logs WHERE {p} ORDER BY ts");
                let on = table.run_with(declared.clone(), &select(&predicate)).await;
                // No severity is 200, and an OR over two columns has no arm.
                let off = select(&format!("(({predicate}) OR severity_num = 200)"));
                let off = table.run_with(declared.clone(), &off).await;
                if !off.text().contains("content=0, prune=0, ") {
                    return Err(format!("{predicate}: still pushed\n{}", off.text()));
                }
                let want: Vec<&String> = input.iter().filter(|b| keeps(tests, b)).collect();
                let got = |ran: &Ran| -> Vec<String> {
                    ran.rows.iter().filter_map(|r| r[1].clone()).collect()
                };
                if got(&on).iter().collect::<Vec<_>>() != want {
                    return Err(format!("{predicate}: {:?}\nwant {want:?}", on.rows));
                }
                if off.rows != on.rows {
                    return Err(format!("{predicate}: unpruned {:?}", off.rows));
                }
                pruned.set(pruned.get() + on.sum("blocks_scanned"));
                unpruned.set(unpruned.get() + off.sum("blocks_scanned"));
            }
            Ok(())
        });
        prop_assert!(failed.is_ok(), "{}", failed.unwrap_err());
    });
    // The cases are not vacuous: pruning dropped blocks the other run decoded.
    let (pruned, unpruned) = (pruned.get(), unpruned.get());
    assert!(pruned + 100 < unpruned, "{pruned} of {unpruned}");
}
