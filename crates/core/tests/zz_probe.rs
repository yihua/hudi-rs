//! A write that fails after its data files are stored, for partition values
//! that storage or the URL parser treats specially, then the next write.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::table::{ReadOptions, Table};

fn batch(id: &str, city: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(StringArray::from(vec![city])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap()
}

fn parquet_files(dir: &Path, out: &mut Vec<String>, base: &Path) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.file_name().is_some_and(|n| n == ".hoodie") {
            continue;
        }
        if p.is_dir() {
            parquet_files(&p, out, base);
        } else if p.extension().is_some_and(|x| x == "parquet") {
            let parent = p.parent().unwrap().strip_prefix(base).unwrap();
            out.push(format!("{parent:?}"));
        }
    }
}

fn mode(p: &Path, m: u32) {
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
}

async fn count(t: &Table) -> String {
    match t.read(&ReadOptions::new()).await {
        Ok(b) => b.iter().map(|b| b.num_rows()).sum::<usize>().to_string(),
        Err(e) => format!("ERR {e}"),
    }
}

#[tokio::test]
async fn zz_rollback_paths() {
    for city in ["plain", "a\u{85}b", "a\tb", "a\rb", "x/../y", ".hoodie."] {
        let tmp = tempfile::tempdir().unwrap();
        // Two levels down, so a path that leaves the table stays in this folder.
        let dir = tmp.path().join("x/table");
        std::fs::create_dir_all(&dir).unwrap();
        let mut t = Table::create(dir.to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        // The value works on its own first.
        let first = t.append([batch("a", city)]).await.map(|_| ()).map_err(|e| e.to_string());
        // The metadata table refuses new files, so the write fails after its
        // data files are stored.
        let mdt = dir.join(".hoodie/metadata/files");
        mode(&mdt, 0o555);
        let failed = t.append([batch("b", city)]).await.is_err();
        mode(&mdt, 0o755);
        let mut before = Vec::new();
        parquet_files(&dir, &mut before, &dir);
        let mut t = Table::new(dir.to_str().unwrap()).await.unwrap();
        let next = t.append([batch("c", "other")]).await.map(|_| ()).map_err(|e| e.to_string());
        let again = t.append([batch("d", "other")]).await.map(|_| ()).map_err(|e| e.to_string());
        let mut after = Vec::new();
        parquet_files(&dir, &mut after, &dir);
        println!(
            "REPRO {city:?} | first {first:?} | second failed {failed} | files {before:?} | next {next:?} | one more {again:?} | files {after:?} | rows {}",
            count(&t).await
        );
    }
}
