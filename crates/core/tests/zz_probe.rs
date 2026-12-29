// PR 1741: filtered reads of files whose footer unit differs from the table's, against an unfiltered read.
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use hudi_core::config::table::TableTypeValue;
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::table::{ReadOptions, Table};
use std::path::Path;
use std::sync::Arc;
fn set_schema(dir: &Path, logical: &str) {
    let path = std::fs::read_dir(dir.join(".hoodie/timeline")).unwrap().map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "commit" || e == "deltacommit")).unwrap();
    let mut c = HoodieCommitMetadata::from_avro_bytes(&std::fs::read(&path).unwrap()).unwrap();
    c.extra_metadata.as_mut().unwrap().insert("schema".into(), format!(r#"{{"type":"record","name":"r","fields":[{{"name":"id","type":"string"}},{{"name":"at","type":{{"type":"long","logicalType":"{logical}"}}}}]}}"#));
    std::fs::write(&path, c.to_avro_bytes().unwrap()).unwrap();
}
async fn rows(dir: &Path, v: &str, filter: Option<(&str, &str, &str)>) -> String {
    let t = match Table::new_with_options(dir.to_str().unwrap(), [("hoodie.read.file.group.reader.version", v)]).await { Ok(t) => t, Err(e) => return format!("open error {e}") };
    let mut o = ReadOptions::new();
    if let Some(f) = filter { o = match o.with_filters([f]) { Ok(o) => o, Err(e) => return format!("filter error {e}") }; }
    match t.read(&o).await {
        Err(e) => format!("error {}", e.to_string().chars().take(140).collect::<String>()),
        Ok(bs) => { let mut out: Vec<String> = bs.iter().flat_map(|x| (0..x.num_rows()).map(|i| ["id", "at"].iter().map(|c| arrow_cast::display::array_value_to_string(&arrow_cast::cast(&x.column_by_name(c).unwrap().slice(i, 1), &if *c == "at" { match x.column_by_name("at").unwrap().data_type() { DataType::Timestamp(u, _) => DataType::Timestamp(*u, None), t => t.clone() } } else { DataType::Utf8 }).unwrap(), 0).unwrap()).collect::<Vec<_>>().join("|")).collect::<Vec<_>>()).collect(); out.sort(); format!("{out:?}") }
    }
}
#[tokio::test]
async fn zz_units() {
    let ms = 1_704_110_400_123i64; // 2024-01-01T12:00:00.123Z
    let us = ms * 1000 + 456;
    let tz: Option<Arc<str>> = Some("UTC".into());
    let cases: Vec<(&str, ArrayRef, &str)> = vec![
        ("milliseconds labelled as microseconds, UTC, table milliseconds", Arc::new(TimestampMicrosecondArray::from(vec![ms, ms + 1000]).with_timezone_opt(tz.clone())), "timestamp-millis"),
        ("milliseconds, UTC, table microseconds", Arc::new(TimestampMillisecondArray::from(vec![ms, ms + 1000]).with_timezone_opt(tz.clone())), "timestamp-micros"),
        ("microseconds, no zone, table milliseconds", Arc::new(TimestampMicrosecondArray::from(vec![us, us + 1_000_000])), "local-timestamp-millis"),
        ("milliseconds, no zone, table microseconds", Arc::new(TimestampMillisecondArray::from(vec![ms, ms + 1000])), "local-timestamp-micros"),
    ];
    for (name, col, logical) in cases {
        for (tn, tt) in [("cow", TableTypeValue::CopyOnWrite), ("mor", TableTypeValue::MergeOnRead)] {
            let dir = tempfile::tempdir().unwrap();
            let mut t = Table::create(dir.path().to_str().unwrap()).with_table_name("t").with_table_type(tt).with_record_key_fields(["id"]).with_metadata_table_enabled(false).create().await.unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("at", col.data_type().clone(), false)]));
            t.append([RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["a", "b"])), col.clone()]).unwrap()]).await.unwrap();
            set_schema(dir.path(), logical);
            let z = if logical.starts_with("local") { "" } else { "Z" };
            for v in ["2", "1"] {
                println!("P7 {name} | {tn} reader {v} | no filter: {}", rows(dir.path(), v, None).await);
                for (op, at) in [(">=", "2024-01-01T00:00:00"), ("<", "2024-01-02T00:00:00"), ("<", "2000-01-01T00:00:00"), ("=", "2024-01-01T12:00:00.123"), (">", "2024-01-01T12:00:01.123"), (">=", "2024-01-01T12:00:01.123456"), ("=", "2024-01-01T12:00:00.123456"), (">", "2024-01-01T12:00:01.123400"), ("<", "2024-01-01T12:00:00.123400"), ("<=", "2024-01-01T12:00:00.123456")] {
                    println!("P7 {name} | {tn} reader {v} | at {op} {at}: {}", rows(dir.path(), v, Some(("at", op, &format!("{at}{z}")))).await);
                }
            }
        }
    }
    let _ = TimeUnit::Second;
}
