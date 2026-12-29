// PR 1698: upsert with update_columns on a copy-on-write table without meta fields, commit-time ordering.
use arrow_array::*;
use hudi_core::table::{ReadOptions, Table, UpsertOptions};
use std::sync::Arc;
fn b(rows: &[(&str, i64, i64)], w: bool) -> RecordBatch {
    let mut c: Vec<(&str, ArrayRef)> = vec![("id", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0)))), ("city", Arc::new(StringArray::from(vec!["sf"; rows.len()]))),
        ("v", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))))];
    if w { c.push(("w", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))))); }
    RecordBatch::try_from_iter(c).unwrap()
}
async fn rows(p: &str) -> String {
    let t = Table::new(p).await.unwrap();
    let mut out = vec![];
    for x in t.read(&ReadOptions::new()).await.unwrap() {
        let g = |n: &str| x.column_by_name(n).map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap());
        for i in 0..x.num_rows() { out.push(["id", "v", "w"].iter().map(|n| g(n).map_or("-".into(), |c| if c.is_null(i) { "null".to_string() } else { c.as_any().downcast_ref::<StringArray>().unwrap().value(i).to_string() })).collect::<Vec<_>>().join("/")); }
    }
    out.sort(); out.join(" ")
}
fn files(p: &std::path::Path) -> usize { std::fs::read_dir(p).map(|d| d.flatten().filter(|e| e.path().is_file()).count()).unwrap_or(0) }
#[tokio::test]
async fn zz_cols() {
    for part in [false, true] { for mdt in [true, false] { for meta in [false, true] {
        for (name, batch, cols) in [("only new keys", b(&[("n", 9, 0)], false), vec!["v"]), ("only new keys, all columns in the batch", b(&[("n", 9, 9)], true), vec!["v"]), ("stored key", b(&[("a", 9, 0)], false), vec!["v"]),
            ("stored key, all columns in the batch", b(&[("a", 9, 9)], true), vec!["v"]), ("stored and new", b(&[("a", 9, 9), ("n", 9, 9)], true), vec!["v"]), ("every column named", b(&[("a", 9, 9)], true), vec!["city", "v", "w"])] {
            let dir = tempfile::tempdir().unwrap(); let p = dir.path().to_str().unwrap();
            let mut c = Table::create(p).with_table_name("t").with_record_key_fields(["id"]).with_populates_meta_fields(meta).with_metadata_table_enabled(mdt);
            if part { c = c.with_partition_fields(["city"]); }
            let mut t = match c.create().await { Ok(t) => t, Err(e) => { println!("P50 part={part} mdt={mdt} meta={meta} | SETUP {e}"); continue } };
            t.append([b(&[("a", 1, 10), ("b", 2, 20)], true)]).await.unwrap();
            let tl = dir.path().join(".hoodie/timeline"); let n = files(&tl);
            let r = t.upsert_with([batch], UpsertOptions { update_columns: Some(cols.iter().map(|c| c.to_string()).collect()), ..Default::default() }).await;
            println!("P50 meta={meta} part={part} mdt={mdt} | {name} | {} | {} | timeline +{}", match r { Ok(_) => "OK".into(), Err(e) => format!("ERR {}", e.to_string().replace('\n', " ").chars().take(150).collect::<String>()) }, rows(p).await, files(&tl) - n);
        }
    } } }
}
