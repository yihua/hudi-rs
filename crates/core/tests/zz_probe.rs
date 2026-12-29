// PR 1622, Codex claims 2 (required decimal, value that rounds past the type) and 3 (reader version 1 with column stats).
use arrow_array::{ArrayRef, Decimal128Array, Float64Array, Int32Array, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use hudi_core::config::table::TableTypeValue;
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::table::{ReadOptions, Table};
use std::path::Path;
use std::sync::Arc;

fn set_schema(dir: &Path, p: u8, s: u8, required: bool) {
    let path = std::fs::read_dir(dir.join(".hoodie/timeline")).unwrap().map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "commit" || e == "deltacommit")).unwrap();
    let mut c = HoodieCommitMetadata::from_avro_bytes(&std::fs::read(&path).unwrap()).unwrap();
    let dec = format!(r#"{{"type":"bytes","logicalType":"decimal","precision":{p},"scale":{s}}}"#);
    let ty = if required { dec } else { format!(r#"["null",{dec}]"#) };
    c.extra_metadata.as_mut().unwrap().insert("schema".into(),
        format!(r#"{{"type":"record","name":"r","fields":[{{"name":"id","type":"string"}},{{"name":"d","type":{ty}}}]}}"#));
    std::fs::write(&path, c.to_avro_bytes().unwrap()).unwrap();
}
async fn create(dir: &Path, tt: &TableTypeValue, col: ArrayRef, ids: &[&str]) {
    let mut t = Table::create(dir.to_str().unwrap()).with_table_name("t").with_table_type(tt.clone())
        .with_record_key_fields(["id"]).create().await.unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Utf8, false),
        arrow_schema::Field::new("d", col.data_type().clone(), false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(ids.to_vec())), col]).unwrap();
    t.append([batch]).await.unwrap();
}
async fn rows(dir: &Path, options: &[(&str, &str)], filter: Option<(&str, &str, &str)>) -> String {
    let t = match Table::new_with_options(dir.to_str().unwrap(), options.iter().copied()).await {
        Ok(t) => t,
        Err(e) => return format!("open error {e}"),
    };
    let mut o = ReadOptions::new();
    if let Some(f) = filter { o = o.with_filters([f]).unwrap(); }
    match t.read(&o).await {
        Err(e) => format!("error {e}"),
        Ok(bs) => {
            let mut out: Vec<String> = bs.iter().flat_map(|x| (0..x.num_rows()).map(|i| ["id", "d"].iter()
                .map(|c| array_value_to_string(x.column_by_name(c).unwrap(), i).unwrap()).map(|v| if v.is_empty() { "null".into() } else { v })
                .collect::<Vec<_>>().join("|")).collect::<Vec<_>>()).collect();
            out.sort();
            format!("{out:?}")
        }
    }
}
fn said<T>(r: hudi_core::error::Result<T>) -> String { r.map(|_| "ok".into()).unwrap_or_else(|e| format!("error {e}")) }
const V1: (&str, &str) = ("hoodie.read.file.group.reader.version", "1");
const V2: (&str, &str) = ("hoodie.read.file.group.reader.version", "2");

#[tokio::test]
async fn zz_required() {
    for tt in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for required in [true, false] {
            // round: only the rounded value is too big; int: too big already, the control
            for name in ["round", "int"] {
                for action in ["read", "upsert b", "delete b", "delete a"] {
                    let dir = tempfile::tempdir().unwrap();
                    let col: ArrayRef = if name == "round" { Arc::new(Float64Array::from(vec![9.995, 2.5])) } else { Arc::new(Int32Array::from(vec![100, 2])) };
                    create(dir.path(), &tt, col, &["a", "b"]).await;
                    set_schema(dir.path(), 3, 2, required);
                    let mut t = Table::new(dir.path().to_str().unwrap()).await.unwrap();
                    let done = match action {
                        "upsert b" => {
                            let d = Decimal128Array::from(vec![300]).with_precision_and_scale(3, 2).unwrap();
                            let schema = Arc::new(arrow_schema::Schema::new(vec![
                                arrow_schema::Field::new("id", arrow_schema::DataType::Utf8, false),
                                arrow_schema::Field::new("d", arrow_schema::DataType::Decimal128(3, 2), !required),
                            ]));
                            said(t.upsert([RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["b"])), Arc::new(d)]).unwrap()]).await)
                        }
                        "delete b" => said(t.delete("id = 'b'").await),
                        "delete a" => said(t.delete("id = 'a'").await),
                        _ => "-".to_string(),
                    };
                    println!("REPRO 2 {tt:?} required={required} {name} | {action}: {done} | reader 2 {} | reader 1 {}",
                        rows(dir.path(), &[V2], None).await, rows(dir.path(), &[V1], None).await);
                }
            }
        }
    }
}

#[tokio::test]
async fn zz_reader1_stats() {
    for tt in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        create(dir.path(), &tt, Arc::new(Float64Array::from(vec![1.005])), &["a"]).await;
        set_schema(dir.path(), 10, 2, false);
        for (n, reader) in [("1", V1), ("2", V2)] {
            for (m, mdt) in [("on", "true"), ("off", "false")] {
                for ro in ["false", "true"] {
                    for (op, value) in [("<", "1.01"), ("=", "1.00"), ("=", "1.01"), (">=", "1.01"), (">", "1.00"), ("<=", "1.00")] {
                        let options = [reader, ("hoodie.metadata.enable", mdt), ("hoodie.read.use.read_optimized.mode", ro)];
                        println!("REPRO 3 {tt:?} reader {n} metadata {m} read_optimized={ro} | d {op} {value} | {}", rows(dir.path(), &options, Some(("d", op, value))).await);
                    }
                }
            }
        }
    }
}
