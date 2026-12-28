//! Each kind of write on a table that holds the log files of a rolled-back bucket resize.
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::index::HoodieKey;
use hudi_core::table::{ReadOptions, Table};
use url::Url;

fn batch(id: i32, v: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("v", DataType::Int32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![id])) as ArrayRef,
            Arc::new(Int32Array::from(vec![v])),
        ],
    )
    .unwrap()
}

fn only_v(v: i32) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)])),
        vec![Arc::new(Int32Array::from(vec![v])) as ArrayRef],
    )
    .unwrap()
}

async fn rows(uri: &str) -> String {
    let t = Table::new(uri).await.unwrap();
    match t.read(&ReadOptions::new()).await {
        Ok(b) => {
            let (mut n, mut five) = (0, vec![]);
            for x in &b {
                let get = |c: &str| x.column_by_name(c).unwrap().as_any().downcast_ref::<Int32Array>().unwrap().clone();
                let (id, v) = (get("id"), get("v"));
                n += id.len();
                five.extend((0..id.len()).filter(|i| id.value(*i) == 5).map(|i| v.value(i)));
            }
            format!("{n} rows, v of id 5: {five:?}")
        }
        Err(e) => format!("error {e}"),
    }
}

#[tokio::test]
async fn zz_writes() {
    let out = std::env::var("PROBE_OUT").unwrap();
    std::fs::create_dir_all(&out).unwrap();
    for zip in ["rollback_active", "rollback_archived"] {
        for op in ["0none", "delete_filter_key", "delete_filter_value", "delete_records", "delete_keys", "update_key", "update_value", "upsert", "overwrite"] {
            let src = hudi_test::extract_test_table_fresh(
                &Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/zz/{zip}.zip")),
            );
            let dir = Path::new(&out).join(format!("{zip}-{op}"));
            assert!(std::process::Command::new("cp").arg("-R").arg(&src).arg(&dir).status().unwrap().success());
            let uri = Url::from_directory_path(&dir).unwrap().to_string();
            let before = rows(&uri).await;
            let mut t = Table::new(&uri).await.unwrap();
            let r = match op {
                "0none" => Ok(()),
                "delete_filter_key" => t.delete("id = 5").await.map(|_| ()),
                "delete_filter_value" => t.delete("v >= 0").await.map(|_| ()),
                "delete_records" => t.delete_records([batch(5, 1_000_000)]).await.map(|_| ()),
                "delete_keys" => t.delete_keys([HoodieKey { record_key: "5".into(), partition_path: "".into() }]).await.map(|_| ()),
                "update_key" => t.update("id = 5", only_v(1_000_000)).await.map(|_| ()),
                "update_value" => t.update("v >= 0", only_v(1_000_000)).await.map(|_| ()),
                "upsert" => t.upsert([batch(5, 1_000_000)]).await.map(|_| ()),
                _ => t.overwrite([batch(5, 1_000_000)]).await.map(|_| ()),
            };
            println!("REPRO {zip} {op}: before {before}; {}; hudi-rs reads {}", r.map_or_else(|e| format!("error {e}"), |_| "ok".into()), rows(&uri).await);
        }
    }
}
