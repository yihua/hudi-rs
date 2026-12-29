//! #1698: what is refused without meta fields, on main and on the PR. Every case prints the answer, the rows after it, and new timeline files.
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Int8Type, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table, UpsertOptions};
use std::path::Path;
use std::sync::Arc;

type Row = (&'static str, &'static str, Option<i64>, Option<&'static str>, bool);
fn batch(rows: &[Row]) -> RecordBatch {
    let s = |f: &dyn Fn(&Row) -> Option<&'static str>| Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>())) as ArrayRef;
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false), Field::new("city", DataType::Utf8, false), Field::new("ts", DataType::Int64, true),
            Field::new("val", DataType::Utf8, true), Field::new("_hoodie_is_deleted", DataType::Boolean, true),
        ])),
        vec![s(&|r| Some(r.0)), s(&|r| Some(r.1)), Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            s(&|r| r.3), Arc::new(BooleanArray::from(rows.iter().map(|r| r.4).collect::<Vec<_>>()))],
    ).unwrap()
}
async fn show(p: &str) -> String {
    let t = Table::new(p).await.unwrap();
    match t.read(&ReadOptions::new()).await {
        Err(e) => format!("READ-ERR {e}"),
        Ok(bs) => { let mut out = vec![]; for b in bs { for i in 0..b.num_rows() {
            let g = |n: &str| { let c = b.column_by_name(n).unwrap(); if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() } };
            out.push(format!("{}/{}/{}/{}", g("id"), g("city"), g("ts"), g("val"))); } } out.sort(); format!("{out:?}") }
    }
}
fn set(d: &Path, kv: &[(&str, &str)]) {
    let f = d.join(".hoodie/hoodie.properties");
    let old = std::fs::read_to_string(&f).unwrap();
    let mut l: Vec<String> = old.lines().filter(|l| !kv.iter().any(|(k, _)| l.starts_with(&format!("{k}=")))).map(String::from).collect();
    l.extend(kv.iter().map(|(k, v)| format!("{k}={v}")));
    std::fs::write(&f, l.join("\n") + "\n").unwrap();
}
fn said<T>(r: hudi_core::error::Result<T>) -> String { match r { Ok(_) => "OK".into(), Err(e) => format!("ERR {}", e.to_string().replace('\n', " ")) } }


fn files(d: &Path) -> usize { std::fs::read_dir(d.join(".hoodie/timeline")).unwrap().filter(|e| e.as_ref().unwrap().path().is_file()).count() }

#[tokio::test]
async fn zz_refusals() {
    const P: &str = "hoodie.record.merge.property.";
    let who = std::env::var("WHO").unwrap();
    let k = |f: &str| format!("{P}hoodie.payload.delete.{f}");
    let own = |v: Vec<(String, &str)>| v.into_iter().map(|(a, b)| (a, b.to_string())).collect::<Vec<_>>();
    let markers: Vec<(&str, Vec<(String, String)>)> = vec![
        ("no marker", vec![]),
        ("marker", own(vec![(k("field"), "val"), (k("marker"), "D")])),
        ("marker without prefix", own(vec![("hoodie.payload.delete.field".into(), "val"), ("hoodie.payload.delete.marker".into(), "D")])),
        ("marker on a column the table lacks", own(vec![(k("field"), "nope"), (k("marker"), "D")])),
        ("field without marker", own(vec![(k("field"), "val")])),
        ("AWS DMS payload", own(vec![("hoodie.compaction.payload.class".into(), "org.apache.hudi.common.model.AWSDmsAvroPayload")])),
        ("MySQL Debezium payload", own(vec![("hoodie.compaction.payload.class".into(), "org.apache.hudi.common.model.debezium.MySqlDebeziumAvroPayload")])),
        ("partial update mode", own(vec![("hoodie.table.partial.update.mode".into(), "IGNORE_DEFAULTS")])),
    ];
    let event = [("hoodie.table.ordering.fields", "ts"), ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"), ("hoodie.record.merge.strategy.id", "eeb8d96f-b1e4-49fd-bbf8-28ac514178e5")];
    let commit = [("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING"), ("hoodie.record.merge.strategy.id", "ce9acb64-bde0-424c-9b91-f6ebba25356d")];
    let cols = |c: &[&str]| Some(c.iter().map(|x| x.to_string()).collect::<Vec<_>>());
    let ops: Vec<(&str, Vec<Row>, Option<Vec<String>>)> = vec![
        ("newer row", vec![("a", "sf", Some(20), Some("a1"), false)], None),
        ("newer row with D", vec![("a", "sf", Some(20), Some("D"), false)], None),
        ("new key", vec![("c", "nyc", Some(20), Some("c1"), false)], None),
        ("update_columns, stored key", vec![("a", "sf", Some(20), Some("a1"), false)], cols(&["val"])),
        ("update_columns, new key", vec![("c", "nyc", Some(20), Some("c1"), false)], cols(&["val"])),
        ("update_columns, key moves", vec![("a", "nyc", Some(20), Some("a1"), false)], cols(&["val"])),
        ("append", vec![("c", "sf", Some(20), Some("c1"), false)], None),
        ("delete", vec![], None),
    ];
    for ver in [8, 9] { for meta in [false, true] { for (mode, props) in [("event", &event[..]), ("commit", &commit[..])] { for (mark, extra) in &markers { for (op, rows, columns) in &ops {
        let d = tempfile::tempdir().unwrap(); let p = d.path().to_str().unwrap();
        let mut t = Table::create(p).with_table_name("t").with_table_version(ver).with_record_key_fields(["id"]).with_partition_fields(["city"]).with_populates_meta_fields(meta).create().await.unwrap();
        t.append([batch(&[("a", "sf", Some(10), Some("a0"), false), ("b", "sf", Some(10), Some("b0"), false)])]).await.unwrap();
        set(d.path(), props); set(d.path(), &extra.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect::<Vec<_>>());
        let before = files(d.path());
        let r = match Table::new(p).await {
            Err(e) => format!("OPEN-ERR {}", e.to_string().replace('\n', " ")),
            Ok(mut t) => match *op {
                "append" => said(t.append([batch(rows)]).await),
                "delete" => said(t.delete("id = 'a'").await),
                _ => said(t.upsert_with([batch(rows)], UpsertOptions { update_columns: columns.clone(), ..Default::default() }).await),
            },
        };
        let after = files(d.path()) as i64 - before as i64;
        println!("P1698 {who} | v{ver} meta={meta} {mode} | {mark} | {op} | {r} | {} | new timeline files {after}", if r.starts_with("OPEN") { String::new() } else { show(p).await });
    } } } } }
}
