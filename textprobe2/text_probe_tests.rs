/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
//! Throwaway probe.
use std::{fs, path::Path, sync::Arc};
use apache_avro::types::Value;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::table::{ReadOptions, Table};
use parquet::arrow::ArrowWriter;
const BASE: &str = "20250101000000000"; const LOG: &str = "20250102000000000";
const FILE_ID: &str = "f0000000-0000-0000-0000-000000000000-0";
const WRITER: &str = r#"{"type":"record","name":"R","namespace":"test","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"default":null},{"name":"_hoodie_record_key","type":["null","string"],"default":null},{"name":"_hoodie_partition_path","type":["null","string"],"default":null},{"name":"_hoodie_file_name","type":["null","string"],"default":null},{"name":"id","type":"string"},{"name":"top","type":{"type":"long","logicalType":"timestamp-micros"}},{"name":"event","type":{"type":"record","name":"Event","fields":[{"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}}]}}]}"#;
const TOP_TEXT: &str = r#"{"type":"record","name":"R","namespace":"test","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"default":null},{"name":"_hoodie_record_key","type":["null","string"],"default":null},{"name":"_hoodie_partition_path","type":["null","string"],"default":null},{"name":"_hoodie_file_name","type":["null","string"],"default":null},{"name":"id","type":"string"},{"name":"top","type":"string"},{"name":"event","type":{"type":"record","name":"Event","fields":[{"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}}]}}]}"#;
const NESTED_TEXT: &str = r#"{"type":"record","name":"R","namespace":"test","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"default":null},{"name":"_hoodie_record_key","type":["null","string"],"default":null},{"name":"_hoodie_partition_path","type":["null","string"],"default":null},{"name":"_hoodie_file_name","type":["null","string"],"default":null},{"name":"id","type":"string"},{"name":"top","type":{"type":"long","logicalType":"timestamp-micros"}},{"name":"event","type":{"type":"record","name":"Event","fields":[{"name":"at","type":"string"}]}}]}"#;
const T0: i64 = 1_704_110_400_000_000;
fn meta(v: &str) -> Value { Value::Union(1, Box::new(Value::String(v.into()))) }
fn write_log(path: &Path) -> usize {
    let schema = apache_avro::Schema::parse_str(WRITER).unwrap();
    let mut content = Vec::new();
    content.extend_from_slice(&3u32.to_be_bytes()); content.extend_from_slice(&2u32.to_be_bytes());
    for (id, t) in [("k1", T0), ("k2", T0 + 1)] {
        let rec = Value::Record(vec![("_hoodie_commit_time".into(), meta(LOG)), ("_hoodie_commit_seqno".into(), meta(id)), ("_hoodie_record_key".into(), meta(id)),
            ("_hoodie_partition_path".into(), meta("")), ("_hoodie_file_name".into(), meta("")), ("id".into(), Value::String(id.into())), ("top".into(), Value::TimestampMicros(t)),
            ("event".into(), Value::Record(vec![("at".into(), Value::TimestampMicros(t))]))]);
        let d = apache_avro::to_avro_datum(&schema, rec).unwrap();
        content.extend_from_slice(&(d.len() as u32).to_be_bytes()); content.extend_from_slice(&d);
    }
    let mut inner = Vec::new();
    for v in [1u32, 3, 2] { inner.extend_from_slice(&v.to_be_bytes()); }
    for (k, v) in [(0u32, LOG), (2u32, WRITER)] { inner.extend_from_slice(&k.to_be_bytes()); inner.extend_from_slice(&(v.len() as u32).to_be_bytes()); inner.extend_from_slice(v.as_bytes()); }
    inner.extend_from_slice(&(content.len() as u64).to_be_bytes()); inner.extend_from_slice(&content); inner.extend_from_slice(&0u32.to_be_bytes());
    let n = (inner.len() + 8) as u64; let mut out = Vec::new();
    out.extend_from_slice(b"#HUDI#"); out.extend_from_slice(&n.to_be_bytes()); out.extend_from_slice(&inner); out.extend_from_slice(&(n + 6).to_be_bytes());
    fs::write(path, &out).unwrap(); out.len()
}
fn write_base(path: &Path) -> u64 {
    let s = |v: &str| -> ArrayRef { Arc::new(StringArray::from(vec![v])) };
    let t: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![T0 - 1]).with_timezone("UTC"));
    let ev: ArrayRef = Arc::new(StructArray::from(vec![(Arc::new(Field::new("at", t.data_type().clone(), false)), t.clone())]));
    let mut f: Vec<Field> = ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"].iter().map(|n| Field::new(*n, DataType::Utf8, true)).collect();
    f.push(Field::new("id", DataType::Utf8, false)); f.push(Field::new("top", t.data_type().clone(), false)); f.push(Field::new("event", ev.data_type().clone(), false));
    let schema = Arc::new(Schema::new(f));
    let b = RecordBatch::try_new(schema.clone(), vec![s(BASE), s("0"), s("k0"), s(""), s(""), s("k0"), t, ev]).unwrap();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap(); w.write(&b).unwrap(); w.close().unwrap();
    fs::metadata(path).unwrap().len()
}
fn commit(root: &Path, file: &str, op: &str, schema: &str, path: &str, base: &str, size: u64) {
    let stat = serde_json::json!({"fileId": FILE_ID, "path": path, "baseFile": base, "prevCommit": BASE, "numWrites": 0, "numDeletes": 0, "numUpdateWrites": 0, "totalWriteBytes": size, "fileSizeInBytes": size, "partitionPath": "", "totalLogBlocks": 0});
    let c = serde_json::json!({"partitionToWriteStats": {"": [stat]}, "compacted": false, "extraMetadata": {"schema": schema}, "operationType": op});
    fs::write(root.join(".hoodie").join(file), c.to_string()).unwrap();
}
async fn probe(label: &str, schema: &str, with_base: bool) {
    let dir = tempfile::tempdir().unwrap(); let root = dir.path();
    fs::create_dir_all(root.join(".hoodie")).unwrap();
    let base = format!("{FILE_ID}_0-1-0_{BASE}.parquet"); let slice = if with_base { BASE } else { LOG };
    if with_base { let n = write_base(&root.join(&base)); commit(root, &format!("{BASE}.commit"), "INSERT", schema, &base, &base, n); }
    let log = format!(".{FILE_ID}_{slice}.log.1_0-2-0"); let n = write_log(&root.join(&log));
    commit(root, &format!("{LOG}.deltacommit"), "UPSERT", schema, &log, if with_base { &base } else { "" }, n as u64);
    fs::write(root.join(".hoodie/hoodie.properties"), ["hoodie.table.name=p", "hoodie.table.type=MERGE_ON_READ", "hoodie.table.version=6", "hoodie.timeline.layout.version=1", "hoodie.table.recordkey.fields=id", "hoodie.record.merge.mode=COMMIT_TIME_ORDERING", "hoodie.table.keygenerator.type=NON_PARTITION", "hoodie.datasource.write.drop.partition.columns=false"].join("\n")).unwrap();
    let table = Table::new(root.to_str().unwrap()).await.unwrap();
    match table.read(&ReadOptions::new()).await {
        Err(e) => println!("TEXT {label}: ERROR {e}"),
        Ok(batches) => {
            let mut rows = vec![];
            for b in &batches {
                let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<StringArray>().unwrap().clone();
                let top = b.column_by_name("top").unwrap(); let ev = b.column_by_name("event").unwrap().as_any().downcast_ref::<StructArray>().unwrap().column(0).clone();
                let show = |a: &ArrayRef, i: usize| match a.as_any().downcast_ref::<StringArray>() { Some(s) => s.value(i).to_string(), None => format!("<{}>", a.data_type()) };
                for i in 0..b.num_rows() { rows.push(format!("{} top={} at={}", ids.value(i), show(top, i), show(&ev, i))); }
            }
            rows.sort(); println!("TEXT {label}: {} rows {rows:?}", rows.len());
        }
    }
}
async fn direct(label: &str, schema: &str) {
    use hudi_core::{config::HudiConfigs, file_group::log_file::{log_block::LogBlockContent, reader::LogFileReader}, storage::Storage, timeline::InstantRange};
    let dir = tempfile::tempdir().unwrap(); let name = format!(".{FILE_ID}_{LOG}.log.1_0-2-0"); write_log(&dir.path().join(&name));
    let configs = Arc::new(HudiConfigs::new([("hoodie.base.path", dir.path().to_str().unwrap())]));
    let storage = Storage::new(Arc::new(std::collections::HashMap::new()), configs.clone()).unwrap();
    let mut reader = LogFileReader::new(configs, storage, &name).await.unwrap().with_reader_schema(Some(schema.to_string()));
    match reader.read_all_blocks(&InstantRange::up_to("20260101000000000", "utc")).await {
        Err(e) => println!("TEXT direct {label}: ERROR {e}"),
        Ok(blocks) => for block in blocks { let rows = match &block.content { LogBlockContent::Records(r) => r.num_data_rows(), _ => 0 };
            println!("TEXT direct {label}: {rows} rows {}", format!("{:?}", block.content).split_once("RecordBatch {").map_or("", |x| x.1).replace('\n', " ").split_whitespace().collect::<Vec<_>>().join(" "));
        },
    }
}
#[tokio::test]
async fn text_probe() {
    direct("nested as text", NESTED_TEXT).await;
    direct("top level as text", TOP_TEXT).await;
}
