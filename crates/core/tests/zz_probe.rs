// PR 1746: reads that end before the commit that wrote the base file.
use arrow_array::*;
use futures::TryStreamExt;
use hudi_core::cdc::CdcFileSplit;
use hudi_core::file_group::file_slice::FileSlicePaths;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::{ReadOptions, Table};
use std::sync::Arc;
fn b(rows: &[(&str, i64)]) -> RecordBatch {
    RecordBatch::try_from_iter([("id", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef), ("v", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef)]).unwrap()
}
fn ids(x: &[RecordBatch]) -> String {
    let mut o = vec![];
    for r in x { let c = arrow_cast::cast(r.column_by_name("id").unwrap(), &arrow_schema::DataType::Utf8).unwrap(); let c = c.as_any().downcast_ref::<StringArray>().unwrap().clone(); let v = arrow_cast::cast(r.column_by_name("v").unwrap(), &arrow_schema::DataType::Int64).unwrap(); let v = v.as_any().downcast_ref::<Int64Array>().unwrap().clone(); for i in 0..r.num_rows() { o.push(format!("{}={}", c.value(i), v.value(i))); } }
    o.sort(); o.join(" ")
}
#[tokio::test]
async fn zz_end() {
    for meta in [true, false] { for mdt in [true, false] {
        let dir = tempfile::tempdir().unwrap(); let p = dir.path().to_str().unwrap();
        let mut t = Table::create(p).with_table_name("t").with_record_key_fields(["id"]).with_populates_meta_fields(meta).with_metadata_table_enabled(mdt).create().await.unwrap();
        let c1 = t.append([b(&[("1", 1), ("2", 2)])]).await.unwrap().requested_time.unwrap();
        let c2 = t.upsert([b(&[("1", 10)])]).await.unwrap().requested_time.unwrap();
        let c3 = t.upsert([b(&[("3", 3)])]).await.unwrap().requested_time.unwrap();
        let s = t.get_file_slices(&ReadOptions::new()).await.unwrap(); let s = &s[0];
        let path = s.base_file_relative_path().unwrap();
        for (en, e) in [("none", None), ("c1", Some(&c1)), ("c2", Some(&c2)), ("c3", Some(&c3))] { for (sn, start) in [("none", None), ("early", Some("20000101000000000")), ("c1", Some(c1.as_str())), ("c2", Some(c2.as_str()))] { for ver in ["1", "2"] {
            let mut o = vec![("hoodie.read.file.group.reader.version".to_string(), ver.to_string())]; if let Some(e) = e { o.push(("hoodie.read.end.timestamp".into(), e.to_string())); }
            if let Some(x) = start { o.push(("hoodie.read.start.timestamp".into(), x.into())); }
            let r = FileGroupReader::new_with_options(p, o).await.unwrap();
            let eager = r.read_file_slice(s, &ReadOptions::new()).await.map(|x| ids(&[x])).unwrap_or_else(|e| format!("ERR {e}").chars().take(120).collect());
            let stream = match r.read_file_slice_stream(s, &ReadOptions::new()).await { Ok(x) => x.try_collect::<Vec<_>>().await.map(|x| ids(&x)).unwrap_or_else(|e| format!("ERR {e}").chars().take(120).collect()), Err(e) => format!("ERR {e}").chars().take(120).collect() };
            println!("P51 meta={meta} mdt={mdt} | end={en} start={sn} v{ver} | eager [{eager}] | stream [{stream}]");
        } } }
        let r = FileGroupReader::new_with_options(p, Vec::<(String, String)>::new()).await.unwrap();
        for (en, e) in [("c2", &c2), ("c3", &c3), ("after c3", &"20991231000000000".to_string())] {
            let slice = serde_free(&path);
            for (n, split) in [("ReplaceCommit", CdcFileSplit::ReplaceCommit(slice.clone())), ("BaseFileDelete", CdcFileSplit::BaseFileDelete(slice))] {
                let out = match r.read_cdc_file_split_stream(e, &split, &ReadOptions::new()).await { Ok(x) => x.try_collect::<Vec<_>>().await.map(|x| ids(&x.into_iter().map(|c| c.rows).collect::<Vec<_>>())).unwrap_or_else(|e| format!("ERR {e}")), Err(e) => format!("ERR {e}") };
                println!("P51 meta={meta} mdt={mdt} | cdc {n} at {en} | deletes [{out}]");
            }
        }
    } }
}
fn serde_free(p: &Option<String>) -> FileSlicePaths { FileSlicePaths { base_file: p.clone(), log_files: vec![] } }
