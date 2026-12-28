// PR 1024: a meta column that the handle ignores, in a type Avro cannot map. Earlier: a staged write whose column type differs from the declared table column. Refused, stored exactly, or changed?
use arrow_array::*;
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use hudi_core::write::CreateHandle;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::sync::Arc;

async fn stage(input: ArrayRef, declared: DataType, extra: Option<(&str, ArrayRef)>) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", declared, true)]));
    let mut h = CreateHandle::builder(dir.path().to_str().unwrap()).with_data_schema(schema).with_partition_path("p=1")
        .with_file_id("group-0").with_write_token("0-1-0").with_task_partition_id(5).with_instant_time("20261201000000001")
        .with_resolved_options([("hoodie.table.name", "test"), ("hoodie.table.type", "COPY_ON_WRITE"), ("hoodie.table.version", "9")])
        .build().map_err(|e| format!("build: {e}"))?;
    let mut cols = vec![("_hoodie_record_key", Arc::new(StringArray::from(vec!["a"])) as ArrayRef), ("v", input)];
    cols.extend(extra);
    let rows = RecordBatch::try_from_iter_with_nullable(cols.into_iter().map(|(n, a)| (n, a, true))).unwrap();
    let path = h.path().to_owned();
    h.write(&rows).await.map_err(|e| format!("write: {e}"))?;
    h.close().await.map_err(|e| format!("close: {e}"))?;
    let file = std::fs::File::open(dir.path().join(path)).unwrap();
    let b = ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap().next().unwrap().unwrap();
    let c = b.column_by_name("v").unwrap();
    Ok(format!("{} {}", c.data_type(), array_value_to_string(c, 0).unwrap()))
}

#[tokio::test]
async fn zz_extra() {
    let int = || Arc::new(Int64Array::from(vec![7])) as ArrayRef;
    let dict = Arc::new(vec!["x"].into_iter().collect::<DictionaryArray<arrow_array::types::Int32Type>>()) as ArrayRef;
    let extras: Vec<(&str, Option<(&str, ArrayRef)>)> = vec![
        ("no extra column", None),
        ("_hoodie_commit_time string", Some(("_hoodie_commit_time", Arc::new(StringArray::from(vec!["1"])) as ArrayRef))),
        ("_hoodie_commit_time all null (Null type)", Some(("_hoodie_commit_time", Arc::new(NullArray::new(1)) as ArrayRef))),
        ("_hoodie_file_name dictionary", Some(("_hoodie_file_name", dict))),
        ("other column, Null type", Some(("other", Arc::new(NullArray::new(1)) as ArrayRef))),
    ];
    for (name, extra) in extras {
        println!("REPRO {name}: {}", match stage(int(), DataType::Int64, extra).await { Ok(v) => format!("STORED {v}"), Err(e) => format!("refused, {e}") });
    }
}
