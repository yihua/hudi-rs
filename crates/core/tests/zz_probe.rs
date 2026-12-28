use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::table::Table;

fn batch(i: i64) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(vec![format!("k{i}")])),
            Arc::new(Int64Array::from(vec![i])),
        ],
    )
    .unwrap()
}

/// Completed commits on the active timeline after each of 60 appends, with the
/// default archival limits (20 to 30).
#[tokio::test]
async fn active_commits() {
    for retained in [None, Some("50"), Some("25")] {
        let dir = tempfile::tempdir().unwrap();
        let mut b = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"]);
        if let Some(retained) = retained {
            b = b.with_option("hoodie.clean.commits.retained", retained);
        }
        let mut table = b.create().await.unwrap();
        let mut counts = Vec::new();
        for i in 0..60 {
            table.append([batch(i)]).await.unwrap();
            let n = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
                .unwrap()
                .filter(|e| e.as_ref().unwrap().file_name().to_str().unwrap().ends_with(".commit"))
                .count();
            counts.push(n);
        }
        println!("REPRO retained={retained:?} most {} counts {counts:?}", counts.iter().max().unwrap());
    }
}
