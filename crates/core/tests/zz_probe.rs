// PR 1745: partial upserts and Table::update on tables with a custom delete marker.
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table, UpsertOptions};

use std::sync::Arc;
fn batch(rows: &[(&str, i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("value", DataType::Int64, false), Field::new("op", DataType::Utf8, false), Field::new("city", DataType::Utf8, false)])),
        vec![Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))), Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
             Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))), Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3)))],
    ).unwrap()
}
async fn rows(dir: &str) -> String {
    let t = Table::new(dir).await.unwrap();
    match t.read(&ReadOptions::new()).await {
        Err(e) => format!("error {e}"),
        Ok(bs) => { let mut v: Vec<String> = bs.iter().flat_map(|b| (0..b.num_rows()).map(|i| ["id", "value", "op", "city"].iter().map(|c| arrow_cast::display::array_value_to_string(b.column_by_name(c).unwrap(), i).unwrap()).collect::<Vec<_>>().join("/")).collect::<Vec<_>>()).collect(); v.sort(); format!("{v:?}") }
    }
}
fn said(r: hudi_core::error::Result<hudi_core::write::WriteResult>) -> String {
    match r { Ok(w) => format!("ok updates {} deletes {}", w.num_updates, w.num_deletes), Err(e) => format!("ERROR {}", e.to_string().chars().take(140).collect::<String>()) }
}
fn partial(c: &[&str]) -> UpsertOptions { UpsertOptions { update_columns: Some(c.iter().map(|s| s.to_string()).collect()), ..Default::default() } }
#[tokio::test]
async fn zz_partial() {
    let stored = [("a", 1, "D", "sf"), ("b", 2, "I", "sf")];
    let live = [("a", 1, "I", "sf"), ("b", 2, "I", "sf")];
    for (tn, tt) in [("cow", TableTypeValue::CopyOnWrite), ("mor", TableTypeValue::MergeOnRead)] {
        for meta in [true, false] {
            for case in ["partial: stored D, incoming U, columns [value]", "partial: stored D, incoming U, columns [value, city], moves", "partial: stored I, incoming D, columns [value]", "partial: stored I, incoming D, columns [value, op]",
                         "partial: stored D, incoming D, columns [value]", "partial: new key, incoming D, columns [value]", "full: stored D, incoming U", "full: stored I, incoming D", "update op=D on a", "update value=5 on a, stored D", "update value=5 on b, stored D elsewhere"] {
                let dir = tempfile::tempdir().unwrap(); let p = dir.path().to_str().unwrap();
                let b = Table::create(p).with_table_name("t").with_table_type(tt.clone()).with_record_key_fields(["id"]).with_partition_fields(["city"]).with_populates_meta_fields(meta)
                    .with_option("hoodie.payload.delete.field", "op").with_option("hoodie.payload.delete.marker", "D").create().await;
                let mut t = match b { Ok(t) => t, Err(e) => { println!("P8 {tn} meta={meta} | create {e}"); break } };
                if let Err(e) = t.append([batch(if case.contains("stored D") { &stored } else { &live })]).await { println!("P8 {tn} meta={meta} | append {e}"); break }
                let one = |c: &str, v: ArrayRef| RecordBatch::try_from_iter([(c.to_string(), v)]).unwrap();
                let r = match case {
                    c if c.starts_with("partial: stored D, incoming D") => t.upsert_with([batch(&[("a", 9, "D", "sf")])], partial(&["value"])).await,
                    c if c.starts_with("partial: new key") => t.upsert_with([batch(&[("c", 9, "D", "sf")])], partial(&["value"])).await,
                    c if c.starts_with("partial: stored D") && c.contains("moves") => t.upsert_with([batch(&[("a", 10, "U", "ny")])], partial(&["value", "city"])).await,
                    c if c.starts_with("partial: stored D") => t.upsert_with([batch(&[("a", 10, "U", "sf")])], partial(&["value"])).await,
                    c if c.ends_with("[value, op]") => t.upsert_with([batch(&[("a", 9, "D", "sf")])], partial(&["value", "op"])).await,
                    c if c.starts_with("partial") => t.upsert_with([batch(&[("a", 9, "D", "sf")])], partial(&["value"])).await,
                    c if c.starts_with("full: stored D") => t.upsert([batch(&[("a", 10, "U", "sf")])]).await,
                    c if c.starts_with("full") => t.upsert([batch(&[("a", 9, "D", "sf")])]).await,
                    c if c.starts_with("update op") => t.update("id = 'a'", one("op", Arc::new(StringArray::from(vec!["D"])))).await,
                    c if c.contains("on a") => t.update("id = 'a'", one("value", Arc::new(Int64Array::from(vec![5])))).await,
                    _ => t.update("id = 'b'", one("value", Arc::new(Int64Array::from(vec![5])))).await,
                };
                println!("P8 {tn} meta={meta} | {case}: {} -> {}", said(r), rows(p).await);
            }
        }
    }
}
