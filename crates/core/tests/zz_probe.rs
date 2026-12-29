//! #1698 @743a500e2, second reader's cases: a null delete with a live row of one upsert, several ordering fields, a missing ordering column.
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use hudi_core::table::{ReadOptions, Table};
use std::sync::Arc;

type Row = (&'static str, &'static str, Option<&'static str>, Option<i64>, &'static str);
fn batch(rows: &[Row], ts: Option<&str>) -> RecordBatch {
    let mut f = vec![Field::new("id", DataType::Utf8, false), Field::new("city", DataType::Utf8, false)];
    let mut c: Vec<ArrayRef> = vec![Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())), Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>()))];
    if let Some(n) = ts { f.push(Field::new(n, DataType::Utf8, true)); c.push(Arc::new(StringArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>()))); }
    f.extend([Field::new("seq", DataType::Int64, true), Field::new("val", DataType::Utf8, true), Field::new("_hoodie_is_deleted", DataType::Boolean, true)]);
    c.push(Arc::new(Int64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())));
    c.push(Arc::new(StringArray::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())));
    c.push(Arc::new(BooleanArray::from(rows.iter().map(|r| r.4 == "del").collect::<Vec<_>>())));
    RecordBatch::try_new(Arc::new(Schema::new(f)), c).unwrap()
}
async fn show(p: &str, city: Option<&str>) -> String {
    let mut o = ReadOptions::new();
    if let Some(c) = city { o = o.with_filters([("city", "=", c)]).unwrap(); }
    let t = match Table::new(p).await { Ok(t) => t, Err(e) => return format!("OPEN-ERR {e}") };
    match t.read(&o).await {
        Err(e) => format!("READ-ERR {e}"),
        Ok(bs) => { let mut out = vec![]; for b in bs { for i in 0..b.num_rows() {
            let g = |n: &str| { let c = b.column_by_name(n).unwrap(); if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() } };
            out.push(format!("{}/{}/{}/{}/{}", g("id"), g("city"), g("ts"), g("seq"), g("val"))); } } out.sort(); format!("{out:?}") }
    }
}

#[tokio::test]
async fn zz_reader2() {
    let who = std::env::var("WHO").unwrap();
    let one = |r: Row| vec![r];
    let cases: Vec<(&str, &str, Vec<Row>, Option<&str>)> = vec![
        ("1a live newer, then null delete", "ts", vec![("a", "sf", Some("6"), Some(1), "a1"), ("a", "sf", None, Some(1), "del")], Some("ts")),
        ("1b null delete, then live newer", "ts", vec![("a", "sf", None, Some(1), "del"), ("a", "sf", Some("6"), Some(1), "a1")], Some("ts")),
        ("2 two fields, null delete", "ts,seq", one(("a", "sf", None, None, "del")), Some("ts")),
        ("3a column missing, same partition", "ts", one(("a", "sf", None, Some(1), "a1")), None),
        ("3b column missing, moves", "ts", one(("a", "ny", None, Some(1), "a1")), None),
        ("3c column TS, moves, older", "ts", one(("a", "ny", Some("3"), Some(1), "a1")), Some("TS")),
        ("4 two fields, older by seq, moves", "ts,seq", one(("a", "ny", Some("5"), Some(3), "a1")), Some("ts")),
        ("5 null live, moves", "ts", one(("a", "ny", None, Some(1), "a1")), Some("ts")),
        ("control newer, moves", "ts", one(("a", "ny", Some("6"), Some(1), "a1")), Some("ts")),
    ];
    for meta in [false, true] { for (case, fields, up, ts) in &cases {
        let d = tempfile::tempdir().unwrap(); let p = d.path().to_str().unwrap();
        let mut t = Table::create(p).with_table_name("t").with_record_key_fields(["id"]).with_partition_fields(["city"]).with_populates_meta_fields(meta).create().await.unwrap();
        t.append([batch(&[("a", "sf", Some("5"), Some(9), "a0"), ("z", "ny", Some("1"), Some(1), "z0")], Some("ts"))]).await.unwrap();
        let f = d.path().join(".hoodie/hoodie.properties");
        let mut l: Vec<String> = std::fs::read_to_string(&f).unwrap().lines().filter(|l| !l.contains("merge.") && !l.contains("ordering.fields")).map(String::from).collect();
        l.extend([format!("hoodie.table.ordering.fields={fields}"), "hoodie.record.merge.mode=EVENT_TIME_ORDERING".into(), "hoodie.record.merge.strategy.id=eeb8d96f-b1e4-49fd-bbf8-28ac514178e5".into()]);
        std::fs::write(&f, l.join("\n") + "\n").unwrap();
        let r = match Table::new(p).await { Err(e) => format!("OPEN-ERR {e}"), Ok(mut t) => match t.upsert([batch(up, *ts)]).await { Ok(_) => "OK".into(), Err(e) => format!("ERR {e}") } }.replace('\n', " ");
        let n = std::fs::read_dir(d.path().join(".hoodie/timeline")).unwrap().count();
        println!("P1698R {who} | meta={meta} | {case} | {} | timeline {n} | all {} | ny {}", r.chars().take(170).collect::<String>(), show(p, None).await, show(p, Some("ny")).await);
    } }
}
