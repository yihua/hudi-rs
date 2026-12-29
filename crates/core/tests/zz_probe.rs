// PR 1024: a shredded Variant batch into a staged handle whose data schema has the plain Variant.
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use hudi_core::write::CreateHandle;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::variant::{VariantArray, VariantType, json_to_variant, shred_variant, unshred_variant, variant_to_json};
use std::sync::Arc;

fn json(col: &ArrayRef) -> Vec<Option<String>> {
    let plain: ArrayRef = Arc::new(unshred_variant(&VariantArray::try_new(col.as_ref()).unwrap()).unwrap().into_inner());
    let two = DataType::Struct(vec![Field::new("metadata", DataType::Binary, false), Field::new("value", DataType::Binary, true)].into());
    let j = variant_to_json(&arrow_cast::cast(&plain, &two).unwrap()).unwrap();
    (0..j.len()).map(|i| (!j.is_null(i)).then(|| j.value(i).to_string())).collect()
}
async fn stage(col: ArrayRef, ext: bool, value_nullable: bool) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let kids = vec![Field::new("metadata", DataType::Binary, false), Field::new("value", DataType::Binary, value_nullable)];
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Struct(kids.into()), true).with_extension_type(VariantType)]));
    let mut h = CreateHandle::builder(dir.path().to_str().unwrap()).with_data_schema(schema).with_partition_path("p=1")
        .with_file_id("group-0").with_write_token("0-1-0").with_task_partition_id(5).with_instant_time("20261201000000001")
        .with_resolved_options([("hoodie.table.name", "test"), ("hoodie.table.type", "COPY_ON_WRITE"), ("hoodie.table.version", "9")])
        .build().map_err(|e| format!("build: {e}"))?;
    let keys: ArrayRef = Arc::new(StringArray::from((0..col.len()).map(|i| format!("k{i}")).collect::<Vec<_>>()));
    let mut f = Field::new("v", col.data_type().clone(), true);
    if ext { f = f.with_extension_type(VariantType); }
    let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("_hoodie_record_key", DataType::Utf8, false), f])), vec![keys, col]).unwrap();
    let path = h.path().to_owned();
    h.write(&rows).await.map_err(|e| format!("write: {}", e.to_string().chars().take(260).collect::<String>()))?;
    h.close().await.map_err(|e| format!("close: {e}"))?;
    let file = std::fs::File::open(dir.path().join(path)).unwrap();
    let b = ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap().next().unwrap().unwrap();
    Ok(format!("{:?}", json(b.column_by_name("v").unwrap())))
}

#[tokio::test]
async fn zz_variant() {
    let x = DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into());
    for (name, docs) in [("residual in every row", vec![r#"{"x":7,"keep":1}"#, r#"{"x":8,"keep":2}"#]), ("one row fully shredded", vec![r#"{"x":7,"keep":1}"#, r#"{"x":8}"#])] {
        let js: ArrayRef = Arc::new(StringArray::from(docs));
        let plain: VariantArray = json_to_variant(&js).unwrap();
        let shredded = shred_variant(&plain, &x).unwrap();
        for (kind, arr) in [("plain", plain), ("shredded", shredded)] {
            let col: ArrayRef = Arc::new(arr.into_inner());
            println!("P2 input {name}, {kind}: {:?} type {}", json(&col), col.data_type());
            for ext in [true, false] { for vn in [false, true] {
                println!("P2 {name}, {kind}, extension {ext}, stored value nullable {vn}: {}",
                    match stage(col.clone(), ext, vn).await { Ok(v) => format!("STORED {v}"), Err(e) => format!("refused, {e}") });
            } }
        }
    }
}
