//! #1698, second reader: a null ordering value, with and without a partition move; and update_columns on an empty commit-time table.
use arrow::array::*;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use hudi_core::table::{ReadOptions, Table, UpsertOptions};
use std::sync::Arc;

fn batch(ty: &DataType, rows: &[(&str, &str, Option<i64>, &str)]) -> RecordBatch {
    let s = |v: Vec<&str>| Arc::new(StringArray::from(v)) as ArrayRef;
    let ts: ArrayRef = Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>()));
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("city", DataType::Utf8, false), Field::new("ts", ty.clone(), true), Field::new("val", DataType::Utf8, true), Field::new("_hoodie_is_deleted", DataType::Boolean, true)])),
        vec![s(rows.iter().map(|r| r.0).collect()), s(rows.iter().map(|r| r.1).collect()), cast(&ts, ty).unwrap(), s(rows.iter().map(|r| r.3).collect()), Arc::new(BooleanArray::from(rows.iter().map(|r| r.3 == "del").collect::<Vec<_>>()))],
    ).unwrap()
}
async fn show(p: &str, city: Option<&str>) -> String {
    let mut o = ReadOptions::new();
    if let Some(c) = city { o = o.with_filters([("city", "=", c)]).unwrap(); }
    match Table::new(p).await.unwrap().read(&o).await {
        Err(e) => format!("READ-ERR {e}"),
        Ok(bs) => { let mut out = vec![]; for b in bs { for i in 0..b.num_rows() {
            let g = |n: &str| { let c = b.column_by_name(n).unwrap(); if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() } };
            out.push(format!("{}/{}/{}/{}", g("id"), g("city"), g("ts"), g("val"))); } } out.sort(); format!("{out:?}") }
    }
}
fn said<T>(r: hudi_core::error::Result<T>) -> String { match r { Ok(_) => "OK".into(), Err(e) => format!("ERR {}", e.to_string().replace('\n', " ")) } }

#[tokio::test]
async fn zz_null_order() {
    let who = std::env::var("WHO").unwrap();
    for meta in [false, true] { for ty in [DataType::Int64, DataType::Float64, DataType::Utf8, DataType::Decimal128(10, 2)] { for (case, stored, city, new) in [
        ("null, same partition", 5, "sf", None), ("null, moves", 5, "ny", None), ("null, moves, stored -5", -5, "ny", None), ("older, moves", 5, "ny", Some(3)), ("newer, moves", 5, "ny", Some(7)), ("newer, same partition", 5, "sf", Some(7)), ("delete with null, same partition", 5, "sf", None), ("delete with null, moves", 5, "ny", None),
    ] {
        let d = tempfile::tempdir().unwrap(); let p = d.path().to_str().unwrap();
        // Main refuses to create such a table, so the settings are written the way Spark stores them.
        let mut t = Table::create(p).with_table_name("t").with_record_key_fields(["id"]).with_partition_fields(["city"]).with_populates_meta_fields(meta).create().await.unwrap();
        t.append([batch(&ty, &[("a", "sf", Some(stored), "a0"), ("z", "ny", Some(1), "z0")])]).await.unwrap();
        let f = d.path().join(".hoodie/hoodie.properties");
        let mut l: Vec<String> = std::fs::read_to_string(&f).unwrap().lines().filter(|l| !l.contains("merge.") && !l.contains("ordering.fields")).map(String::from).collect();
        l.extend(["hoodie.table.ordering.fields=ts", "hoodie.record.merge.mode=EVENT_TIME_ORDERING", "hoodie.record.merge.strategy.id=eeb8d96f-b1e4-49fd-bbf8-28ac514178e5"].map(String::from));
        std::fs::write(&f, l.join("\n") + "\n").unwrap();
        let mut t = Table::new(p).await.unwrap();
        let r = said(t.upsert([batch(&ty, &[("a", city, new, if case.starts_with("delete") { "del" } else { "a1" })])]).await);
        let n = std::fs::read_dir(d.path().join(".hoodie/timeline")).unwrap().count();
        println!("P1698N {who} | meta={meta} {ty} | {case} | {r} | timeline {n} | all {} | ny {} | sf {}", show(p, None).await, show(p, Some("ny")).await, show(p, Some("sf")).await);
    } } }
    for meta in [false, true] {
        let d = tempfile::tempdir().unwrap(); let p = d.path().to_str().unwrap();
        let mut t = Table::create(p).with_table_name("t").with_record_key_fields(["id"]).with_partition_fields(["city"]).with_populates_meta_fields(meta).create().await.unwrap();
        let r = said(t.upsert_with([batch(&DataType::Int64, &[("a", "sf", Some(1), "a0")])], UpsertOptions { update_columns: Some(vec!["val".into()]), ..Default::default() }).await);
        println!("P1698N {who} | meta={meta} commit-time | update_columns, empty table | {r} | {}", show(p, None).await);
    }
}
