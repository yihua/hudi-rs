// PR 1024: a shredded Variant batch into a staged handle whose data schema has the plain Variant.
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use hudi_core::write::CreateHandle;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::variant::{VariantArray, VariantType, json_to_variant, unshred_variant, variant_to_json};
use std::sync::Arc;

fn json(col: &ArrayRef) -> Vec<Option<String>> {
    let plain: ArrayRef = Arc::new(unshred_variant(&VariantArray::try_new(col.as_ref()).unwrap()).unwrap().into_inner());
    let two = DataType::Struct(vec![Field::new("metadata", DataType::Binary, false), Field::new("value", DataType::Binary, true)].into());
    let j = variant_to_json(&arrow_cast::cast(&plain, &two).unwrap()).unwrap();
    (0..j.len()).map(|i| (!j.is_null(i)).then(|| j.value(i).to_string())).collect()
}
async fn stage(kids: Vec<Field>, ext: bool) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let js: ArrayRef = Arc::new(StringArray::from(vec![r#"{"x":7}"#, r#"{"x":8}"#]));
    let plain: ArrayRef = Arc::new(json_to_variant(&js).unwrap().into_inner());
    let plain = plain.as_any().downcast_ref::<StructArray>().unwrap();
    let cols: Vec<ArrayRef> = kids.iter().map(|k| arrow_cast::cast(plain.column_by_name(k.name()).unwrap(), k.data_type()).unwrap()).collect();
    let ty = DataType::Struct(kids.clone().into());
    let col: ArrayRef = Arc::new(StructArray::new(kids.into(), cols, None));
    let schema = Arc::new(Schema::new(vec![Field::new("v", ty.clone(), true).with_extension_type(VariantType)]));
    let mut h = CreateHandle::builder(dir.path().to_str().unwrap()).with_data_schema(schema).with_partition_path("p=1")
        .with_file_id("group-0").with_write_token("0-1-0").with_task_partition_id(5).with_instant_time("20261201000000001")
        .with_resolved_options([("hoodie.table.name", "test"), ("hoodie.table.type", "COPY_ON_WRITE"), ("hoodie.table.version", "9")])
        .build().map_err(|e| format!("build: {e}"))?;
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["k0", "k1"]));
    let mut f = Field::new("v", ty, true);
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
async fn zz_untagged() {
    let f = |n: &str, t: DataType, null: bool| Field::new(n, t, null);
    for (name, t) in [("Binary", DataType::Binary), ("BinaryView", DataType::BinaryView), ("LargeBinary", DataType::LargeBinary)] {
        for (shape, kids) in [
            ("metadata, value", vec![f("metadata", t.clone(), false), f("value", t.clone(), false)]),
            ("value, metadata", vec![f("value", t.clone(), false), f("metadata", t.clone(), false)]),
            ("metadata, nullable value", vec![f("metadata", t.clone(), false), f("value", t.clone(), true)]),
            ("nullable metadata, nullable value", vec![f("metadata", t.clone(), true), f("value", t.clone(), true)]),
        ] { for ext in [true, false] {
            println!("P2 {name} [{shape}], batch column tagged {ext}: {}", match stage(kids.clone(), ext).await { Ok(v) => format!("STORED {v}"), Err(e) => format!("refused, {e}") });
        } }
    }
}
